import { mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import {
  type AutobiographyKind,
  type RayAutobiographyEntry,
  RAY_BODY_KERNEL_PROTOCOL,
  RAY_DEFAULT_ALIASES,
  RAY_DEFAULT_NAME,
  RAY_FREE_ENERGY_DEFAULT_RATIO_BP,
  RAY_HOME_MANIFEST_PROTOCOL,
  RAY_HOME_SUBDIRS,
  commandReferencesRayKernel,
  commandReferencesRayProtectedPath,
  createDefaultBodyKernel,
  expandTildeHomePrefix,
  getRayProtectedPaths,
  isPathInsideRoot,
  isRayCredentialPath,
  isRayEnergyPath,
  isRayKernelPath,
  isRayProtectedPath,
  isWithinAllowedHomes,
  resolveConfiguredRayHome,
} from '../src/index.js'

const dirs: string[] = []
afterEach(() => {
  while (dirs.length > 0) {
    rmSync(dirs.pop()!, { recursive: true, force: true })
  }
})

describe('ray-home contracts', () => {
  test('createDefaultBodyKernel produces immutable strict-owner defaults', () => {
    const kernel = createDefaultBodyKernel(1_700_000_000_000)
    expect(kernel.protocol).toBe(RAY_BODY_KERNEL_PROTOCOL)
    expect(kernel.fundamentalStance).toEqual({
      strictOwnerPrecedence: true,
      noOwnerHarm: true,
      aspirationsUseFreeEnergyOnly: true,
    })
    expect(kernel.energy.freeEnergyRatioBp).toBe(RAY_FREE_ENERGY_DEFAULT_RATIO_BP)
    expect(kernel.credentialsExcludedFromRayHome).toBe(true)
    expect(kernel.externalSideEffectsRequireAuthorization).toBe(true)
    expect(kernel.independentVerifierRequired).toBe(true)
    expect(kernel.rollbackEnabled).toBe(true)
    expect(RAY_DEFAULT_NAME).toBe('文鳐')
    expect(RAY_DEFAULT_ALIASES).toEqual(['Ray', '小鳐'])
    expect(RAY_HOME_MANIFEST_PROTOCOL).toBe('ray-home/manifest/v1')
  })

  test('kernel path and allowed home guards handle traversal and arbitrary disk paths', () => {
    const dshHome = '/var/lib/dsh'
    const rayHome = '/mnt/disk2/ray-home'

    expect(isRayKernelPath(rayHome, '/mnt/disk2/ray-home/kernel')).toBe(true)
    expect(isRayKernelPath(rayHome, '/mnt/disk2/ray-home/kernel/kernel.json')).toBe(true)
    expect(isRayKernelPath(rayHome, '/mnt/disk2/ray-home/self/../kernel/proposals.json')).toBe(true)
    expect(isRayKernelPath(rayHome, '/mnt/disk2/ray-home/self/self-model.json')).toBe(false)
    expect(isPathInsideRoot(rayHome, '/mnt/disk2/ray-home/state/policy.sqlite')).toBe(true)
    expect(isPathInsideRoot(rayHome, '/mnt/disk2/ray-home-evil/kernel.json')).toBe(false)

    expect(isWithinAllowedHomes('/mnt/disk2/ray-home/state/memory.sqlite', dshHome, rayHome)).toBe(true)
    expect(isWithinAllowedHomes('/tmp/outside.sqlite', dshHome, rayHome)).toBe(false)

    expect(commandReferencesRayKernel('cat /mnt/disk2/ray-home/kernel/kernel.json', rayHome)).toBe(true)
    expect(commandReferencesRayKernel('echo "{}" > $RAY_HOME/kernel/kernel.json', rayHome)).toBe(true)
    expect(commandReferencesRayKernel('sed -i s/a/b/ kernel/kernel.json', rayHome, rayHome)).toBe(true)
    expect(commandReferencesRayKernel('ls /mnt/disk2/ray-home/self/self-model.json', rayHome, '/tmp/ws')).toBe(false)
  })

  test('resolveConfiguredRayHome rejects existing, dangling, and ancestor symlinks', () => {
    const root = mkdtempSync(join(tmpdir(), 'ray-home-sym-'))
    dirs.push(root)
    const realTarget = join(root, 'real-target')
    mkdirSync(realTarget, { recursive: true })
    const existingSym = join(root, 'existing-sym')
    symlinkSync(realTarget, existingSym)
    const danglingSym = join(root, 'dangling-sym')
    symlinkSync(join(root, 'missing-target'), danglingSym)
    const ancestorSym = join(root, 'ancestor-sym')
    symlinkSync(realTarget, ancestorSym)

    expect(() => resolveConfiguredRayHome(existingSym, { HOME: root })).toThrow(/symbolic link|symlink/i)
    expect(() => resolveConfiguredRayHome(danglingSym, { HOME: root })).toThrow(/symbolic link|symlink/i)
    expect(() => resolveConfiguredRayHome(join(ancestorSym, 'nested', 'ray'), { HOME: root })).toThrow(/symbolic link|symlink/i)
    expect(() => resolveConfiguredRayHome(undefined, { HOME: root, RAY_HOME: existingSym })).toThrow(/symbolic link|symlink/i)
  })

  test('symlink-aware kernel, energy, credential, and traversal protection helpers', () => {
    const root = realpathSync(mkdtempSync(join(tmpdir(), 'ray-home-prot-')))
    dirs.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')
    mkdirSync(join(rayHome, 'kernel'), { recursive: true })
    mkdirSync(join(rayHome, 'energy'), { recursive: true })
    mkdirSync(join(rayHome, 'credentials'), { recursive: true })
    mkdirSync(workspace, { recursive: true })
    writeFileSync(join(rayHome, 'kernel', 'kernel.json'), '{}', 'utf8')
    writeFileSync(join(rayHome, 'energy', 'energy.sqlite'), '', 'utf8')
    writeFileSync(join(rayHome, 'credentials', 'owner.key'), 'secret', 'utf8')

    // Symlink inside workspace pointing to kernel.json and energy/ and credentials/
    const symKernel = join(workspace, 'escape-kernel.json')
    const symEnergyDir = join(workspace, 'escape-energy')
    const symCred = join(workspace, 'escape-owner.key')
    symlinkSync(join(rayHome, 'kernel', 'kernel.json'), symKernel)
    symlinkSync(join(rayHome, 'energy'), symEnergyDir)
    symlinkSync(join(rayHome, 'credentials', 'owner.key'), symCred)

    expect(isRayKernelPath(rayHome, symKernel)).toBe(true)
    expect(isRayEnergyPath(rayHome, join(symEnergyDir, 'energy.sqlite-wal'))).toBe(true)
    expect(isRayCredentialPath(rayHome, symCred)).toBe(true)
    expect(isRayProtectedPath(rayHome, symKernel)).toBe(true)
    expect(isRayProtectedPath(rayHome, join(symEnergyDir, 'energy.sqlite-shm'))).toBe(true)
    expect(isRayProtectedPath(rayHome, symCred)).toBe(true)
    expect(isRayProtectedPath(rayHome, join(workspace, 'normal.txt'))).toBe(false)

    // Ancestor symlink to rayHome
    const linkedRayHome = join(root, 'ray-link')
    symlinkSync(rayHome, linkedRayHome)
    expect(isRayProtectedPath(linkedRayHome, join(rayHome, 'kernel', 'proposals.json'))).toBe(true)
    expect(isRayProtectedPath(rayHome, join(linkedRayHome, 'energy', 'energy.sqlite'))).toBe(true)

    const protectedList = getRayProtectedPaths(linkedRayHome)
    expect(protectedList).toContain(join(rayHome, 'kernel'))
    expect(protectedList).toContain(join(rayHome, 'energy'))
    expect(protectedList).toContain(join(rayHome, 'credentials'))
    expect(protectedList).toContain(join(rayHome, 'credentials-keychain'))
    expect(new Set(protectedList).size).toBe(protectedList.length)

    // Enumerates credential-suffix files under self/ without hiding self-model.json
    mkdirSync(join(rayHome, 'self'), { recursive: true })
    writeFileSync(join(rayHome, 'self', 'owner.key'), 'private-key', 'utf8')
    writeFileSync(join(rayHome, 'self', 'self-model.json'), '{"name":"Ray"}', 'utf8')
    const protectedWithKey = getRayProtectedPaths(rayHome)
    expect(protectedWithKey).toContain(join(rayHome, 'self', 'owner.key'))
    expect(protectedWithKey).not.toContain(join(rayHome, 'self', 'self-model.json'))
    expect(RAY_HOME_SUBDIRS).toContain('credentials')
    expect(RAY_HOME_SUBDIRS).toContain('credentials-keychain')

    // Relative traversal outside rayHome (workspace is sibling of rayHome)
    expect(commandReferencesRayKernel('cat ../ray-home/kernel/kernel.json', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayKernel('cd ../ray-home && cat kernel/kernel.json', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayKernel('env -C ../ray-home cat kernel/kernel.json', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayKernel('env --chdir=../ray-home cat kernel/kernel.json', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayProtectedPath('cd ../ray-home; cat credentials-keychain/master.key', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayProtectedPath('env -C ../ray-home cat energy/energy.sqlite', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayProtectedPath('env -C ../ray-home ls state/notes.txt', rayHome, workspace)).toBe(false)
    expect(commandReferencesRayProtectedPath('sqlite3 ../ray-home/energy/energy.sqlite .tables', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayProtectedPath('cat ../ray-home/credentials/owner.key', rayHome, workspace)).toBe(true)
    expect(commandReferencesRayProtectedPath('cat ./normal.txt', rayHome, workspace)).toBe(false)
    expect(commandReferencesRayKernel('cd /tmp && ls kernel', rayHome, workspace)).toBe(false)
  })

  test('tilde expansion catches ~/./.ray, ~/sub/../.ray, ~/<customRayHome>, and cd ~ chains', () => {
    const root = realpathSync(mkdtempSync(join(tmpdir(), 'ray-home-tilde-')))
    dirs.push(root)
    const fakeHome = join(root, 'home')
    const defaultRay = join(fakeHome, '.ray')
    const customRay = join(fakeHome, 'custom-ray')
    const workspace = join(root, 'ws')
    mkdirSync(defaultRay, { recursive: true })
    mkdirSync(customRay, { recursive: true })
    mkdirSync(workspace, { recursive: true })

    const origHome = process.env['HOME']
    process.env['HOME'] = fakeHome
    try {
      expect(expandTildeHomePrefix('~/./.ray/kernel/kernel.json')).toBe(`${fakeHome}/./.ray/kernel/kernel.json`)
      expect(commandReferencesRayKernel('cat ~/./.ray/kernel/kernel.json', defaultRay, workspace)).toBe(true)
      expect(commandReferencesRayProtectedPath('sqlite3 ~/sub/../.ray/energy/energy.sqlite .tables', defaultRay, workspace)).toBe(true)
      expect(commandReferencesRayKernel('cat ~/custom-ray/kernel/kernel.json', customRay, workspace)).toBe(true)
      expect(commandReferencesRayProtectedPath('cat ~/custom-ray/credentials/owner.key', customRay, workspace)).toBe(true)
      expect(commandReferencesRayKernel('cd ~ && cat .ray/kernel/kernel.json', defaultRay, workspace)).toBe(true)
      expect(commandReferencesRayKernel('*** Begin Patch\n*** Update File: ~/./.ray/kernel/kernel.json\n*** End Patch', defaultRay)).toBe(true)
    } finally {
      if (origHome === undefined) delete process.env['HOME']
      else process.env['HOME'] = origHome
    }
  })

  test('supports evolution-adopted AutobiographyKind and targetRef fields', () => {
    const kind: AutobiographyKind = 'evolution-adopted'
    const entry: RayAutobiographyEntry = {
      protocol: 'ray-autobiography/v1',
      entryId: 'evo-1',
      timestamp: 1_700_000_000_000,
      kind,
      summary: 'Adopted behavioral rule',
      reason: 'Repeated failure observed',
      targetRef: 'evolution:rule-123',
    }
    expect(entry.kind).toBe('evolution-adopted')
    expect(entry.targetRef).toBe('evolution:rule-123')
  })
})
