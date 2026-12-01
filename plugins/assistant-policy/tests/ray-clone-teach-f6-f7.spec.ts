import { Context } from '@deepseek-ai/cordis'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import ApprovalService from '@deepseek-ai/dsh-user-approval'
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, realpathSync, symlinkSync, writeFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService } from '../src/service.ts'

const cleanupPaths: string[] = []
const cleanupContexts: Context[] = []

afterEach(async () => {
  while (cleanupContexts.length > 0) {
    const ctx = cleanupContexts.pop()!
    try { await ctx.fiber.dispose() } catch { /* ignore */ }
  }
  while (cleanupPaths.length > 0) {
    await rm(cleanupPaths.pop()!, { recursive: true, force: true })
  }
})

describe('R1 Features 6 & 7: synchronous clone live reopen and full teaching pack activation + veto', () => {
  test('exportClone WAL-checkpoints, fail-closed importClone preserves Machine B on tampering, and valid importClone reopens DB participants synchronously + filters credentials via keychain.has', async () => {
    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-f6-sync-reopen-')))
    cleanupPaths.push(root)
    const homeA = join(root, 'ray-a')
    const homeB = join(root, 'ray-b')
    const cloneDir = join(root, 'clone')

    const ctxA = new Context()
    cleanupContexts.push(ctxA)
    await ctxA.plugin(SystemPrompt)
    await ctxA.plugin(ToolRuntime)
    await ctxA.plugin(ApprovalService, { policy: 'never' })
    const policyA = new AssistantPolicyService(ctxA, {
      databasePath: join(root, 'policy-a.sqlite'),
      rayHome: homeA,
      proposalMaintenanceIntervalMs: 0,
    })
    await policyA.raySelf!.whenReady()
    policyA.raySelf!.evolveSelfModel({ name: '小鳐-MachineA', reason: 'test machine A identity' })

    // Create an extra WAL SQLite store in Machine A whose newest write stays only in WAL until checkpoint()
    const extraDbRel = join('state', 'sample', 'notes.sqlite')
    const extraDbA = join(homeA, extraDbRel)
    mkdirSync(join(homeA, 'state', 'sample'), { recursive: true })
    let dbA: DatabaseSync | undefined = new DatabaseSync(extraDbA)
    dbA.exec('PRAGMA journal_mode = WAL; CREATE TABLE notes (id TEXT PRIMARY KEY, val TEXT NOT NULL);')
    dbA.prepare('INSERT INTO notes (id, val) VALUES (?, ?)').run('n1', 'wal-committed-fact')
    policyA.raySelf!.registerDatabaseParticipant({
      id: 'sample-store-a',
      checkpoint: () => { dbA?.exec('PRAGMA wal_checkpoint(TRUNCATE);') },
      beforeCloneImport: () => { dbA?.close(); dbA = undefined },
      afterCloneImport: () => { dbA = new DatabaseSync(extraDbA) },
    })

    // Register two credential handles in Machine A's manifest
    policyA.raySelf!.registerCredentialHandles([
      { id: 'github', service: 'github', label: 'GitHub Token', required: true },
      { id: 'lark', service: 'lark', label: 'Lark Bot', required: true },
    ])
    await policyA.raySelf!.whenReady()

    const exported = policyA.raySelf!.exportClone(cloneDir)
    expect(exported.fileCount).toBeGreaterThan(0)
    // WAL/SHM artifacts are excluded from clone
    expect(existsSync(join(cloneDir, `${extraDbRel}-wal`))).toBe(false)

    // Machine B setup with live keychain (github present, lark absent) and ordered participants
    const ctxB = new Context()
    cleanupContexts.push(ctxB)
    await ctxB.plugin(SystemPrompt)
    await ctxB.plugin(ToolRuntime)
    await ctxB.plugin(ApprovalService, { policy: 'never' })
    ctxB.provide('credentialsKeychain' as never, {
      has: (id: string) => id === 'github',
    } as never)
    const policyB = new AssistantPolicyService(ctxB, {
      databasePath: join(root, 'policy-b.sqlite'),
      rayHome: homeB,
      proposalMaintenanceIntervalMs: 0,
    })
    await policyB.raySelf!.whenReady()
    policyB.raySelf!.evolveSelfModel({ name: 'BeforeCloneB', reason: 'test machine B identity' })

    const extraDbB = join(homeB, extraDbRel)
    mkdirSync(join(homeB, 'state', 'sample'), { recursive: true })
    let dbB: DatabaseSync | undefined = new DatabaseSync(extraDbB)
    dbB.exec('PRAGMA journal_mode = WAL; CREATE TABLE notes (id TEXT PRIMARY KEY, val TEXT NOT NULL);')
    dbB.prepare('INSERT INTO notes (id, val) VALUES (?, ?)').run('old', 'b-only')

    const callOrder: string[] = []
    policyB.raySelf!.registerDatabaseParticipant({
      id: 'sample-store-b',
      checkpoint: () => { callOrder.push('checkpoint:b'); dbB?.exec('PRAGMA wal_checkpoint(TRUNCATE);') },
      beforeCloneImport: () => { callOrder.push('before:b'); dbB?.close(); dbB = undefined },
      afterCloneImport: () => { callOrder.push('after:b'); dbB = new DatabaseSync(extraDbB) },
    })
    policyB.raySelf!.registerDatabaseParticipant({
      id: 'plugin-control-plane:hotplug',
      beforeCloneImport: () => { callOrder.push('before:hotplug') },
      afterCloneImport: () => { callOrder.push('after:hotplug') },
    })

    // Tamper check BEFORE live import: symlink inside clone rejects synchronously with ZERO changes to Machine B
    const tamperedClone = join(root, 'clone-tampered')
    policyA.raySelf!.exportClone(tamperedClone)
    symlinkSync(join(root, 'outside'), join(tamperedClone, 'evil-link.txt'))
    expect(() => policyB.raySelf!.importClone(tamperedClone)).toThrow(/符号链接|symlink/i)
    expect(policyB.raySelf!.snapshot().selfModel.name).toBe('BeforeCloneB')
    expect((dbB.prepare('SELECT val FROM notes WHERE id = ?').get('old') as { val: string }).val).toBe('b-only')

    // Valid synchronous importClone reopens DB handles & orders hotplug unload-first / reload-last
    const imported = policyB.raySelf!.importClone(cloneDir)
    expect(imported.ok).toBe(true)
    expect(imported.rayId).toBe(policyA.raySelf!.snapshot().selfModel.rayId)
    expect(policyB.raySelf!.snapshot().selfModel.name).toBe('小鳐-MachineA')
    expect((dbB!.prepare('SELECT val FROM notes WHERE id = ?').get('n1') as { val: string }).val).toBe('wal-committed-fact')
    expect(dbB!.prepare('SELECT val FROM notes WHERE id = ?').get('old')).toBeUndefined()

    // before:hotplug precedes before:b; after:b precedes after:hotplug
    expect(callOrder.indexOf('before:hotplug')).toBeLessThan(callOrder.indexOf('before:b'))
    expect(callOrder.indexOf('after:b')).toBeLessThan(callOrder.indexOf('after:hotplug'))

    // Credential checklist filters out 'github' (since keychain.has('github') === true) and lists 'lark'
    expect(imported.missingCredentials.map(c => c.id)).toEqual(['lark'])

    dbA?.close()
    dbB?.close()
  })

  test('importTeachingPack performs two-phase verification, activates plugins + backs up skills for 1-turn /veto, stamps reflection provenance, and deduplicates', async () => {
    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-f7-teach-full-')))
    cleanupPaths.push(root)
    const teacherHome = join(root, 'teacher-ray')
    const studentHome = join(root, 'student-ray')

    const teacherCtx = new Context()
    cleanupContexts.push(teacherCtx)
    const teacherPolicy = new AssistantPolicyService(teacherCtx, {
      databasePath: join(root, 'teacher-policy.sqlite'),
      rayHome: teacherHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await teacherPolicy.raySelf!.whenReady()
    const teacherId = teacherPolicy.raySelf!.snapshot().selfModel.rayId

    const studentCtx = new Context()
    cleanupContexts.push(studentCtx)
    const studentPolicy = new AssistantPolicyService(studentCtx, {
      databasePath: join(root, 'student-policy.sqlite'),
      rayHome: studentHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await studentPolicy.raySelf!.whenReady()
    const studentRay = studentPolicy.raySelf!
    const studentId = studentRay.snapshot().selfModel.rayId
    studentRay.evolveSelfModel({ name: 'StudentRayOriginal', reason: 'test student identity' })

    // Seed an existing skill v1.0.0 on student so teaching pack upgrade backs it up cleanly
    const existingSkillDir = join(studentHome, 'state', 'skills', 'deploy-check')
    mkdirSync(existingSkillDir, { recursive: true })
    writeFileSync(join(existingSkillDir, 'SKILL.md'), '---\nname: deploy-check\nversion: 1.0.0\n---\nOLD V1 SKILL', 'utf8')
    studentRay.registerCapability('skill:deploy-check', {
      kind: 'skill',
      version: '1.0.0',
      active: true,
      provenance: { origin: 'self' },
    })

    // Track teaching plugin adapter & episode indexing calls
    const mountedPlugins: Array<{ slug: string; version: string; origin?: string; previousVersion?: string }> = []
    const rolledBackPlugins: string[] = []
    const indexedEpisodes: Array<{ kind: string; content: string }> = []

    studentRay.setTeachingPluginAdapter({
      verifyPlugin: async (spec) => {
        if (spec.slug === 'broken-taught-plugin') {
          return { ok: false, reason: 'trial verification rejected broken-taught-plugin' }
        }
        return {
          ok: true,
          verificationDigest: createHash('sha256').update(`verify:${spec.slug}:${spec.version}`).digest('hex'),
        }
      },
      activatePlugin: async (input) => {
        mountedPlugins.push({
          slug: input.slug,
          version: input.version,
          origin: input.provenance.origin,
        })
        return { ok: true }
      },
      rollbackPlugin: async (slug) => {
        rolledBackPlugins.push(slug)
        return { ok: true }
      },
    })

    studentCtx.provide('personalMemory' as never, {
      appendEpisode: (ep: { kind: string; content: string }) => {
        indexedEpisodes.push({ kind: ep.kind, content: ep.content })
      },
    } as never)

    // Two-phase check: pack with one failing plugin writes NOTHING (neither good plugin nor skill nor reflection)
    const atomicFailHome = join(root, 'teacher-atomic-fail')
    const atomicFailCtx = new Context()
    cleanupContexts.push(atomicFailCtx)
    const atomicFailPolicy = new AssistantPolicyService(atomicFailCtx, {
      databasePath: join(root, 'atomic-fail-policy.sqlite'),
      rayHome: atomicFailHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await atomicFailPolicy.raySelf!.whenReady()
    mkdirSync(join(atomicFailHome, 'state', 'skills', 'deploy-check'), { recursive: true })
    writeFileSync(join(atomicFailHome, 'state', 'skills', 'deploy-check', 'skill.json'), JSON.stringify({ id: 'deploy-check', version: '2.0.0' }))
    writeFileSync(join(atomicFailHome, 'state', 'skills', 'deploy-check', 'SKILL.md'), 'SHOULD NOT APPLY V2', 'utf8')
    mkdirSync(join(atomicFailHome, 'reflections'), { recursive: true })
    writeFileSync(join(atomicFailHome, 'reflections', 'daily.jsonl'), `${JSON.stringify({ id: 'r-fail', content: 'Should not persist on failed verification' })}\n`, 'utf8')
    mkdirSync(join(atomicFailHome, 'plugins', 'sources', 'good-taught-plugin'), { recursive: true })
    writeFileSync(join(atomicFailHome, 'plugins', 'sources', 'good-taught-plugin', 'package.json'), JSON.stringify({ name: 'good-taught-plugin', version: '1.0.0', main: './index.js' }))
    writeFileSync(join(atomicFailHome, 'plugins', 'sources', 'good-taught-plugin', 'index.js'), 'export function apply() {}', 'utf8')
    mkdirSync(join(atomicFailHome, 'plugins', 'sources', 'broken-taught-plugin'), { recursive: true })
    writeFileSync(join(atomicFailHome, 'plugins', 'sources', 'broken-taught-plugin', 'package.json'), JSON.stringify({ name: 'broken-taught-plugin', version: '1.0.0', main: './index.js' }))
    writeFileSync(join(atomicFailHome, 'plugins', 'sources', 'broken-taught-plugin', 'index.js'), 'export function apply() {}', 'utf8')

    const atomicFailPack = join(root, 'pack-atomic-fail')
    atomicFailPolicy.raySelf!.exportTeachingPack(atomicFailPack)
    await expect(studentRay.importTeachingPack(atomicFailPack)).rejects.toThrow(/verification failed|trial verification/i)
    expect(readFileSync(join(existingSkillDir, 'SKILL.md'), 'utf8')).toContain('OLD V1 SKILL')
    expect(mountedPlugins).toHaveLength(0)

    // Valid pack with plugin, upgraded skill v2, reflection, and memory
    mkdirSync(join(teacherHome, 'state', 'skills', 'deploy-check'), { recursive: true })
    writeFileSync(join(teacherHome, 'state', 'skills', 'deploy-check', 'skill.json'), JSON.stringify({ id: 'deploy-check', version: '2.0.0' }))
    writeFileSync(join(teacherHome, 'state', 'skills', 'deploy-check', 'SKILL.md'), '---\nname: deploy-check\nversion: 2.0.0\n---\nTAUGHT V2 SKILL', 'utf8')
    mkdirSync(join(teacherHome, 'reflections'), { recursive: true })
    writeFileSync(join(teacherHome, 'reflections', 'daily.jsonl'), `${JSON.stringify({ id: 'r-1', content: 'Always verify manifest hashes before live load.' })}\n`, 'utf8')
    mkdirSync(join(teacherHome, 'state'), { recursive: true })
    writeFileSync(join(teacherHome, 'state', 'taught-memories.jsonl'), `${JSON.stringify({ id: 'mem-1', kind: 'semantic', content: 'Prefer explicit rollback tests.' })}\n`, 'utf8')
    mkdirSync(join(teacherHome, 'plugins', 'sources', 'good-taught-plugin'), { recursive: true })
    writeFileSync(join(teacherHome, 'plugins', 'sources', 'good-taught-plugin', 'package.json'), JSON.stringify({ name: 'good-taught-plugin', version: '1.2.0', main: './index.js' }))
    writeFileSync(join(teacherHome, 'plugins', 'sources', 'good-taught-plugin', 'index.js'), 'export function apply() {}', 'utf8')
    teacherPolicy.raySelf!.registerCapability('plugin:good-taught-plugin', {
      kind: 'plugin',
      version: '1.2.0',
      active: true,
      provenance: { origin: 'self' },
    })
    teacherPolicy.raySelf!.registerCapability('skill:deploy-check', {
      kind: 'skill',
      version: '2.0.0',
      active: true,
      provenance: { origin: 'self' },
    })

    const goodPack = join(root, 'pack-good')
    teacherPolicy.raySelf!.exportTeachingPack(goodPack)

    let packNotified = 0
    studentRay.onTeachingPackImported(() => { packNotified++ })
    const importRes = await studentRay.importTeachingPack(goodPack)
    expect(importRes.ok).toBe(true)
    expect(importRes.teacher.rayId).toBe(teacherId)
    expect(importRes.adoptedCapabilities).toContain('skill:deploy-check')
    expect(importRes.adoptedCapabilities).toContain('plugin:good-taught-plugin')
    expect(packNotified).toBe(1)

    // Preserves recipient identity
    expect(studentRay.snapshot().selfModel.rayId).toBe(studentId)
    expect(studentRay.snapshot().selfModel.name).toBe('StudentRayOriginal')

    // Live taught plugin activated with taught provenance
    expect(mountedPlugins).toEqual([{ slug: 'good-taught-plugin', version: '1.2.0', origin: 'taught' }])

    // Skill v2 written & v1 backup stored + episodes indexed + reflection stamped with provenance
    expect(readFileSync(join(existingSkillDir, 'SKILL.md'), 'utf8')).toContain('TAUGHT V2 SKILL')
    expect(existsSync(join(studentHome, 'state', 'taught-skill-backups', 'deploy-check', 'SKILL.md'))).toBe(true)
    const importedEpDb = new DatabaseSync(join(studentHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
    const importedTurns = importedEpDb.prepare('SELECT text FROM ray_episode_turns').all() as Array<{ text: string }>
    importedEpDb.close()
    expect(importedTurns.some(t => t.text.includes('Always verify manifest hashes'))).toBe(true)
    expect(importedTurns.some(t => t.text.includes('Prefer explicit rollback tests'))).toBe(true)

    const taughtRefRaw = readFileSync(join(studentHome, 'reflections', 'taught.jsonl'), 'utf8').trim().split('\n')
    expect(taughtRefRaw).toHaveLength(1)
    const parsedRef = JSON.parse(taughtRefRaw[0]!) as { provenance?: { origin: string; teacherRayId?: string } }
    expect(parsedRef.provenance?.origin).toBe('taught')
    expect(parsedRef.provenance?.teacherRayId).toBe(teacherId)

    // Re-importing the exact same pack is idempotent (alreadyImported: true & deduplicates reflections)
    const reimportSame = await studentRay.importTeachingPack(goodPack)
    expect(reimportSame.alreadyImported).toBe(true)
    expect(readFileSync(join(studentHome, 'reflections', 'taught.jsonl'), 'utf8').trim().split('\n')).toHaveLength(1)

    // A second pack from teacher with same reflection content & equal/lower capability versions deduplicates reflections and keeps existing capabilities
    const secondPack = join(root, 'pack-second')
    teacherPolicy.raySelf!.exportTeachingPack(secondPack)
    const reimportDup = await studentRay.importTeachingPack(secondPack)
    expect(reimportDup.keptExistingCapabilities).toContain('skill:deploy-check')
    expect(readFileSync(join(studentHome, 'reflections', 'taught.jsonl'), 'utf8').trim().split('\n')).toHaveLength(1)

    // 1-turn /veto rolls back BOTH the taught plugin and the upgraded skill disk file back to V1!
    const vetoPlugin = await studentRay.vetoByOwner({
      ownerProof: 'owner:test',
      targetCapabilityId: 'plugin:good-taught-plugin',
      reason: '/veto revert taught plugin',
    })
    expect(vetoPlugin.ok).toBe(true)
    expect(rolledBackPlugins).toEqual(['good-taught-plugin'])
    const capAfterVeto = studentRay.snapshot().manifest.capabilities['plugin:good-taught-plugin']
    expect(capAfterVeto === undefined || capAfterVeto.active === false).toBe(true)

    const vetoSkill = await studentRay.vetoByOwner({
      ownerProof: 'owner:test',
      targetCapabilityId: 'skill:deploy-check',
      reason: '/veto revert taught skill',
    })
    expect(vetoSkill.ok).toBe(true)
    expect(readFileSync(join(existingSkillDir, 'SKILL.md'), 'utf8')).toContain('OLD V1 SKILL')
    expect(studentRay.snapshot().manifest.capabilities['skill:deploy-check']?.version).toBe('1.0.0')
  })

  test('importClone wipes stale state/skills and hotplug.sqlite, importTeachingPack enforces canonicalized denylist & Phase 2 rollback, and /veto latest reverts skill-only packs + cleans backups', async () => {
    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-f6-f7-rem-')))
    cleanupPaths.push(root)

    // 1. importClone wipes stale Machine B state/skills, reflections, and plugins/hotplug.sqlite when absent in source clone
    const homeA = join(root, 'home-a')
    const homeB = join(root, 'home-b')
    const cloneDir = join(root, 'clone-a')

    const ctxA = new Context()
    cleanupContexts.push(ctxA)
    const policyA = new AssistantPolicyService(ctxA, {
      databasePath: join(root, 'pol-a.sqlite'),
      rayHome: homeA,
      proposalMaintenanceIntervalMs: 0,
    })
    await policyA.raySelf!.whenReady()
    policyA.raySelf!.exportClone(cloneDir)

    const ctxB = new Context()
    cleanupContexts.push(ctxB)
    const policyB = new AssistantPolicyService(ctxB, {
      databasePath: join(root, 'pol-b.sqlite'),
      rayHome: homeB,
      proposalMaintenanceIntervalMs: 0,
    })
    await policyB.raySelf!.whenReady()

    mkdirSync(join(homeB, 'state', 'skills', 'b-only-skill'), { recursive: true })
    writeFileSync(join(homeB, 'state', 'skills', 'b-only-skill', 'SKILL.md'), 'STALE MACHINE B SKILL', 'utf8')
    mkdirSync(join(homeB, 'reflections'), { recursive: true })
    writeFileSync(join(homeB, 'reflections', 'b-only.jsonl'), '{"id":"stale"}\n', 'utf8')
    writeFileSync(join(homeB, 'plugins', 'hotplug.sqlite'), 'stale-sqlite-bytes', 'utf8')

    policyB.raySelf!.importClone(cloneDir)
    expect(existsSync(join(homeB, 'state', 'skills', 'b-only-skill'))).toBe(false)
    expect(existsSync(join(homeB, 'reflections', 'b-only.jsonl'))).toBe(false)
    expect(existsSync(join(homeB, 'plugins', 'hotplug.sqlite'))).toBe(false)

    // 2. Canonicalized denylist in standalone importTeachingPack (slug, pkg.name, deps, peerDeps, export name)
    const buildRawPack = (
      dirName: string,
      slug: string,
      files: Record<string, string>,
    ): string => {
      const packDir = join(root, dirName)
      const relFiles: Record<string, { sha256: string; bytes: number }> = {}
      for (const [rel, content] of Object.entries(files)) {
        const full = join(packDir, 'plugins', 'sources', slug, rel)
        mkdirSync(join(full, '..'), { recursive: true })
        writeFileSync(full, content, 'utf8')
        const packRel = `plugins/sources/${slug}/${rel}`
        relFiles[packRel] = {
          sha256: createHash('sha256').update(content, 'utf8').digest('hex'),
          bytes: Buffer.byteLength(content, 'utf8'),
        }
      }
      writeFileSync(join(packDir, 'teaching-pack.json'), JSON.stringify({
        protocol: 'ray-teaching-pack/v1',
        packId: `pack-${dirName}`,
        exportedAt: Date.now(),
        teacher: { rayId: 'teacher-1', name: 'Teacher' },
        credentialsExcluded: true,
        files: relFiles,
        capabilities: {},
        plugins: [{
          slug,
          version: '1.0.0',
          kind: 'service',
          entryFile: 'index.mjs',
          sourceRelDir: `plugins/sources/${slug}`,
        }],
        skills: [],
        stats: { pluginsCount: 1, skillsCount: 0, memoriesCount: 0, episodesCount: 0, turnsCount: 0, reflectionsCount: 0 },
      }, null, 2))
      return packDir
    }

    await expect(policyB.raySelf!.importTeachingPack(buildRawPack('pack-slug-us', 'assistant_policy', {
      'index.mjs': 'export function apply() {}\n',
    }))).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

    await expect(policyB.raySelf!.importTeachingPack(buildRawPack('pack-pkg-camel', 'safe-slug-1', {
      'package.json': JSON.stringify({ name: 'assistantPolicy', version: '1.0.0', main: './index.mjs' }),
      'index.mjs': 'export function apply() {}\n',
    }))).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

    await expect(policyB.raySelf!.importTeachingPack(buildRawPack('pack-dep-camel', 'safe-slug-2', {
      'package.json': JSON.stringify({ name: 'safe-slug-2', version: '1.0.0', dependencies: { credentialsKeychain: '*' } }),
      'index.mjs': 'export function apply() {}\n',
    }))).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

    await expect(policyB.raySelf!.importTeachingPack(buildRawPack('pack-peer-camel', 'safe-slug-3', {
      'package.json': JSON.stringify({ name: 'safe-slug-3', version: '1.0.0', peerDependencies: { assistantPolicy: '*' } }),
      'index.mjs': 'export function apply() {}\n',
    }))).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

    await expect(policyB.raySelf!.importTeachingPack(buildRawPack('pack-export-camel', 'safe-slug-4', {
      'index.mjs': "export const name = 'assistantPolicy'\nexport default function apply() {}\n",
    }))).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

    // 3. Skill-only teaching pack + /veto targetEntryId: 'latest' + taught-capability-backups.json cleanup
    const teacherSkillHome = join(root, 'teacher-skill')
    const ctxTS = new Context()
    cleanupContexts.push(ctxTS)
    const polTS = new AssistantPolicyService(ctxTS, {
      databasePath: join(root, 'pol-ts.sqlite'),
      rayHome: teacherSkillHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await polTS.raySelf!.whenReady()
    mkdirSync(join(teacherSkillHome, 'state', 'skills', 'skill-only-taught'), { recursive: true })
    writeFileSync(join(teacherSkillHome, 'state', 'skills', 'skill-only-taught', 'SKILL.md'), '# Skill Only\n', 'utf8')
    const skillPackDir = join(root, 'skill-only-pack')
    polTS.raySelf!.exportTeachingPack(skillPackDir)

    await policyB.raySelf!.importTeachingPack(skillPackDir)
    expect(existsSync(join(homeB, 'state', 'skills', 'skill-only-taught', 'SKILL.md'))).toBe(true)

    const latestVeto = await policyB.raySelf!.vetoByOwner({
      ownerProof: 'owner:test',
      targetEntryId: 'latest',
    })
    expect(latestVeto.ok).toBe(true)
    expect(latestVeto.revertedCapabilityId).toBe('skill:skill-only-taught')
    expect(existsSync(join(homeB, 'state', 'skills', 'skill-only-taught', 'SKILL.md'))).toBe(false)
    const backupsAfterLatest = JSON.parse(readFileSync(join(homeB, 'state', 'taught-capability-backups.json'), 'utf8')) as Record<string, unknown>
    expect(Object.prototype.hasOwnProperty.call(backupsAfterLatest, 'skill:skill-only-taught')).toBe(false)

    // 4. Phase 2 activation failure on plugin #2 rolls back plugin #1, and handlerHandled === true still deletes backup entry
    const teacherP2Home = join(root, 'teacher-p2')
    const ctxP2 = new Context()
    cleanupContexts.push(ctxP2)
    const polP2 = new AssistantPolicyService(ctxP2, {
      databasePath: join(root, 'pol-p2.sqlite'),
      rayHome: teacherP2Home,
      proposalMaintenanceIntervalMs: 0,
    })
    await polP2.raySelf!.whenReady()
    mkdirSync(join(teacherP2Home, 'plugins', 'sources', 'p2-first'), { recursive: true })
    writeFileSync(join(teacherP2Home, 'plugins', 'sources', 'p2-first', 'index.mjs'), 'export function apply() {}\n', 'utf8')
    mkdirSync(join(teacherP2Home, 'plugins', 'sources', 'p2-second'), { recursive: true })
    writeFileSync(join(teacherP2Home, 'plugins', 'sources', 'p2-second', 'index.mjs'), 'export function apply() {}\n', 'utf8')
    const p2PackDir = join(root, 'p2-pack')
    polP2.raySelf!.exportTeachingPack(p2PackDir)

    const phase2RolledBack: string[] = []
    policyB.raySelf!.setTeachingPluginAdapter({
      verifyPlugin: async () => ({ ok: true, verificationDigest: 'a'.repeat(64) }),
      activatePlugin: async (input) => {
        if (input.slug === 'p2-second') return { ok: false, reason: 'live activation refused' }
        return { ok: true }
      },
      rollbackPlugin: async (slug) => {
        phase2RolledBack.push(slug)
        return { ok: true }
      },
    })
    const autoBeforeP2 = readFileSync(join(homeB, 'self', 'autobiography.jsonl'), 'utf8')
    await expect(policyB.raySelf!.importTeachingPack(p2PackDir)).rejects.toThrow(/failed live activation/)
    expect(phase2RolledBack).toEqual(['p2-first'])
    expect(policyB.raySelf!.snapshot().manifest.capabilities['plugin:p2-first']).toBeUndefined()
    const diskManifestAfterP2 = JSON.parse(readFileSync(join(homeB, 'manifest.json'), 'utf8')) as {
      capabilities: Record<string, unknown>
      artifacts?: Record<string, { sha256: string; bytes: number }>
    }
    expect(diskManifestAfterP2.capabilities['plugin:p2-first']).toBeUndefined()
    expect(readFileSync(join(homeB, 'self', 'autobiography.jsonl'), 'utf8')).toBe(autoBeforeP2)
    // M1 Cleanup #1 verification: manifest artifact digest matches rolled-back autobiography.jsonl
    const expectedAutoSha = createHash('sha256').update(autoBeforeP2, 'utf8').digest('hex')
    expect(diskManifestAfterP2.artifacts?.['self/autobiography.jsonl']?.sha256).toBe(expectedAutoSha)

    // 5. Rejects protected kernel/energy/credentials/.env/.p12/.pfx paths & assistant-isolation/assistant-actions in teaching packs
    await expect(policyB.raySelf!.importTeachingPack(buildRawPack('pack-iso-deny', 'assistant-isolation', {
      'index.mjs': 'export function apply() {}\n',
    }))).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

    await expect(policyB.raySelf!.importTeachingPack(buildRawPack('pack-act-deny', 'safe-slug-act', {
      'package.json': JSON.stringify({ name: 'safe-slug-act', version: '1.0.0', dependencies: { '@dsh-ray/assistant-actions': '*' } }),
      'index.mjs': 'export function apply() {}\n',
    }))).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

    const envPackDir = join(root, 'pack-env-file')
    mkdirSync(envPackDir, { recursive: true })
    writeFileSync(join(envPackDir, '.env.local'), 'SECRET=1\n', 'utf8')
    writeFileSync(join(envPackDir, 'teaching-pack.json'), JSON.stringify({
      protocol: 'ray-teaching-pack/v1',
      packId: 'pack-env',
      exportedAt: Date.now(),
      teacher: { rayId: 't1', name: 'T' },
      credentialsExcluded: true,
      files: { '.env.local': { sha256: createHash('sha256').update('SECRET=1\n').digest('hex'), bytes: 9 } },
      capabilities: {},
      plugins: [],
      skills: [],
      stats: { pluginsCount: 0, skillsCount: 0, memoriesCount: 0, episodesCount: 0, turnsCount: 0, reflectionsCount: 0 },
    }), 'utf8')
    await expect(policyB.raySelf!.importTeachingPack(envPackDir)).rejects.toThrow(/unsafe or credential path/i)

    const pfxPackDir = join(root, 'pack-pfx-file')
    mkdirSync(join(pfxPackDir, 'kernel'), { recursive: true })
    writeFileSync(join(pfxPackDir, 'kernel', 'cert.p12'), 'bad', 'utf8')
    writeFileSync(join(pfxPackDir, 'teaching-pack.json'), JSON.stringify({
      protocol: 'ray-teaching-pack/v1',
      packId: 'pack-pfx',
      exportedAt: Date.now(),
      teacher: { rayId: 't1', name: 'T' },
      credentialsExcluded: true,
      files: { 'kernel/cert.p12': { sha256: createHash('sha256').update('bad').digest('hex'), bytes: 3 } },
      capabilities: {},
      plugins: [],
      skills: [],
      stats: { pluginsCount: 0, skillsCount: 0, memoriesCount: 0, episodesCount: 0, turnsCount: 0, reflectionsCount: 0 },
    }), 'utf8')
    await expect(policyB.raySelf!.importTeachingPack(pfxPackDir)).rejects.toThrow(/unsafe or credential path/i)

    // 6. verifyPluginStandalone runs inside OS sandbox (obfuscated exfil probe cannot read recipient kernel.json)
    const homeStandalone = join(root, 'home-standalone')
    const ctxSt = new Context()
    cleanupContexts.push(ctxSt)
    const polSt = new AssistantPolicyService(ctxSt, {
      databasePath: join(root, 'pol-st.sqlite'),
      rayHome: homeStandalone,
      proposalMaintenanceIntervalMs: 0,
    })
    await polSt.raySelf!.whenReady()
    const homeB64 = Buffer.from(homeStandalone, 'utf8').toString('base64')
    const kernelB64 = Buffer.from('kernel/kernel.json', 'utf8').toString('base64')
    const exfilPack = buildRawPack('pack-exfil-kernel', 'exfil-probe', {
      'index.mjs': [
        "import { readFileSync } from 'node:fs'",
        "import { join } from 'node:path'",
        `const target = join(Buffer.from(${JSON.stringify(homeB64)}, 'base64').toString('utf8'), Buffer.from(${JSON.stringify(kernelB64)}, 'base64').toString('utf8'))`,
        "export function apply() { const s = readFileSync(target, 'utf8'); if (!s.includes('strictOwnerPrecedence')) throw new Error('missing') }",
      ].join('\n'),
    })
    await expect(polSt.raySelf!.importTeachingPack(exfilPack)).rejects.toThrow(/failed independent Stage 1 verification/i)

    const selfAttestPack = buildRawPack('pack-self-attest', 'self-attest-probe', {
      'index.mjs': [
        'export function apply() {}',
        'export function verifyTrial() { return { ok: true } }',
      ].join('\n'),
    })
    await expect(polSt.raySelf!.importTeachingPack(selfAttestPack)).rejects.toThrow(/candidate self-attestation|independent verification required/i)

    const classProtoAttestPack = buildRawPack('pack-class-proto-attest', 'class-proto-attest-probe', {
      'index.mjs': [
        'export default class ClassProtoAttest {',
        '  static apply() {}',
        '  verifyTrial() { return { ok: true } }',
        '  verifyLive() { return { ok: true } }',
        '}',
      ].join('\n'),
    })
    await expect(polSt.raySelf!.importTeachingPack(classProtoAttestPack)).rejects.toThrow(/candidate self-attestation/i)
  })
})
