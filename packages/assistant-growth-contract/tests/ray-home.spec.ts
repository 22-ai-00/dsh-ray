import { chmodSync, mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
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
  RAY_NON_REVOCABLE_AUTOBIOGRAPHY_KINDS,
  RAY_REVOCABLE_AUTOBIOGRAPHY_KINDS,
  capabilityRefFromEntry,
  commandReferencesRayKernel,
  commandReferencesRayProtectedPath,
  createDefaultBodyKernel,
  expandTildeHomePrefix,
  filterKernelExtraWritableRoots,
  getRayProtectedPaths,
  getRayWritableSubtrees,
  isPathInsideRoot,
  isRayCredentialPath,
  isRayEnergyPath,
  isRayKernelPath,
  isRayProtectedPath,
  isRevocableTargetRef,
  isWithinAllowedHomes,
  matchesRequestedCapabilityTarget,
  normalizeKernelExtraWritableRoots,
  probeLinuxBwrapUsernsSync,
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

  test('supports memory-consolidation and wiki-update AutobiographyKinds and revocable targetRef helpers', () => {
    const mcKind: AutobiographyKind = 'memory-consolidation'
    const wikiKind: AutobiographyKind = 'wiki-update'
    const mcEntry: RayAutobiographyEntry = {
      protocol: 'ray-autobiography/v1',
      entryId: 'mc-entry-1',
      timestamp: 1_700_000_000_001,
      kind: mcKind,
      summary: 'Consolidated duplicate memory facts',
      reason: 'Reflection consolidation',
      targetRef: 'memory-consolidation:mc-1',
    }
    const wikiEntry: RayAutobiographyEntry = {
      protocol: 'ray-autobiography/v1',
      entryId: 'wiki-entry-1',
      timestamp: 1_700_000_000_002,
      kind: wikiKind,
      summary: 'Updated architecture wiki page',
      reason: 'Autonomous wiki synthesis',
      targetRef: 'wiki:arch-overview:3',
    }

    expect(RAY_REVOCABLE_AUTOBIOGRAPHY_KINDS.has('memory-consolidation')).toBe(true)
    expect(RAY_REVOCABLE_AUTOBIOGRAPHY_KINDS.has('wiki-update')).toBe(true)
    expect(RAY_NON_REVOCABLE_AUTOBIOGRAPHY_KINDS.has('reflection')).toBe(true)
    expect(isRevocableTargetRef('memory-consolidation:mc-1')).toBe(true)
    expect(isRevocableTargetRef('wiki:arch-overview:3')).toBe(true)
    expect(isRevocableTargetRef('kernel:1')).toBe(false)
    expect(capabilityRefFromEntry(mcEntry)).toBe('memory-consolidation:mc-1')
    expect(capabilityRefFromEntry(wikiEntry)).toBe('wiki:arch-overview:3')
    expect(matchesRequestedCapabilityTarget(mcEntry, 'memory-consolidation:mc-1')).toBe(true)
    expect(matchesRequestedCapabilityTarget(mcEntry, 'memory-consolidation:other')).toBe(false)
    expect(matchesRequestedCapabilityTarget(wikiEntry, 'wiki:arch-overview:3')).toBe(true)
    expect(matchesRequestedCapabilityTarget(wikiEntry, 'wiki:arch-overview')).toBe(true)
    expect(matchesRequestedCapabilityTarget(wikiEntry, 'wiki:arch-overview:2')).toBe(false)
  })

  test('getRayWritableSubtrees returns bounded Ray Home subtrees excluding kernel/self/state DBs', () => {
    const root = realpathSync(mkdtempSync(join(tmpdir(), 'ray-home-writable-')))
    dirs.push(root)
    const rayHome = join(root, 'ray-home')
    mkdirSync(rayHome, { recursive: true })
    const subtrees = getRayWritableSubtrees(rayHome)
    expect(subtrees).toContain(join(rayHome, 'plugins', 'sources'))
    expect(subtrees).toContain(join(rayHome, 'tmp'))
    expect(subtrees).toContain(join(rayHome, 'tmp', 'sandbox-cache'))
    expect(subtrees).toContain(join(rayHome, 'state', 'assistant-work-items', 'work'))
    expect(subtrees).not.toContain(rayHome)
    expect(subtrees).not.toContain(join(rayHome, 'kernel'))
    expect(subtrees).not.toContain(join(rayHome, 'self'))
    expect(subtrees).not.toContain(join(rayHome, 'state'))
  })

  test('normalizeKernelExtraWritableRoots filters overbroad and relative paths', () => {
    expect(normalizeKernelExtraWritableRoots([
      '/',
      '/etc',
      '/tmp',
      'relative/path',
      '/data00/projects/app',
      '/data00/projects/app/../app2',
      '/data00/projects/app',
    ])).toEqual(['/data00/projects/app', '/data00/projects/app2'])
  })

  test('filterKernelExtraWritableRoots rejects overbroad roots and protected home subpaths', () => {
    const root = realpathSync(mkdtempSync(join(tmpdir(), 'ray-extra-roots-')))
    dirs.push(root)
    const homeDir = join(root, 'home')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const extraAllowed = join(root, 'extra-allowed')
    const symToSelf = join(root, 'sym-to-self')
    mkdirSync(join(rayHome, 'self'), { recursive: true })
    mkdirSync(join(dshHome, 'credentials-keychain'), { recursive: true })
    mkdirSync(extraAllowed, { recursive: true })
    mkdirSync(homeDir, { recursive: true })
    symlinkSync(join(rayHome, 'self'), symToSelf)

    expect(filterKernelExtraWritableRoots([
      '/',
      '/data00',
      homeDir,
      rayHome,
      join(rayHome, 'self'),
      symToSelf,
      dshHome,
      join(dshHome, 'credentials-keychain'),
      extraAllowed,
      join(rayHome, 'plugins', 'sources'),
    ], { homeDir, rayHome, dshHome, platform: 'linux' })).toEqual([
      extraAllowed,
      join(rayHome, 'plugins', 'sources'),
    ].sort((a, b) => a.length - b.length || a.localeCompare(b)))
  })

  test('filterKernelExtraWritableRoots fails closed on ELOOP, >16-hop chains, multi-hop dangling chains, and unexpected stat errors across linux & darwin', () => {
    if (process.platform === 'win32') return
    const root = mkdtempSync(join(tmpdir(), 'ray-extra-eloop-'))
    dirs.push(root)
    const privFolders = join(root, 'private', 'var', 'folders')
    const simBase = join(root, 'var', 'folders', 'xx', 'T')
    mkdirSync(join(privFolders, 'xx', 'T'), { recursive: true })
    mkdirSync(join(root, 'var'), { recursive: true })
    symlinkSync(privFolders, join(root, 'var', 'folders'))

    const homeDir = join(simBase, 'home')
    const rayHome = join(simBase, 'ray-home')
    const dshHome = join(simBase, 'dsh-home')
    const extraAllowed = join(simBase, 'extra-allowed')
    mkdirSync(join(rayHome, 'self'), { recursive: true })
    mkdirSync(dshHome, { recursive: true })
    mkdirSync(homeDir, { recursive: true })
    mkdirSync(extraAllowed, { recursive: true })

    // 1. Symlink loops: self-loop, 2-node loop (+ nested), relative loop
    const loopSelf = join(simBase, 'loop-self')
    symlinkSync(loopSelf, loopSelf)
    const loopA = join(simBase, 'loop-a')
    const loopB = join(simBase, 'loop-b')
    symlinkSync(loopB, loopA)
    symlinkSync(loopA, loopB)
    const relLoopA = join(simBase, 'rel-loop-a')
    const relLoopB = join(simBase, 'rel-loop-b')
    symlinkSync('rel-loop-b', relLoopA)
    symlinkSync('rel-loop-a', relLoopB)

    // 2. 10-hop acyclic dangling chain into <rayHome>/self/future
    let dang10 = join(rayHome, 'self', 'future')
    for (let i = 1; i <= 10; i += 1) {
      const next = join(simBase, `dang-${i}`)
      symlinkSync(dang10, next)
      dang10 = next
    }

    // 3. >16-hop symlink chain (18 hops) even when pointing to an allowed directory
    let deepAllowed = join(extraAllowed, 'future-sub')
    for (let i = 1; i <= 18; i += 1) {
      const next = join(simBase, `deep-allowed-${i}`)
      symlinkSync(deepAllowed, next)
      deepAllowed = next
    }

    // 4. Unexpected lstatSync error (EACCES when non-root)
    const lockedDir = join(simBase, 'locked-dir')
    mkdirSync(join(lockedDir, 'inside'), { recursive: true })
    const isNonRoot = typeof process.getuid === 'function' && process.getuid() !== 0
    if (isNonRoot) {
      chmodSync(lockedDir, 0o000)
    }

    try {
      for (const platform of ['linux', 'darwin'] as const) {
        const filtered = filterKernelExtraWritableRoots([
          extraAllowed,
          loopSelf,
          loopA,
          join(loopA, 'nested'),
          relLoopA,
          join(dang10, 'nested'),
          deepAllowed,
          join(deepAllowed, 'nested'),
          ...(isNonRoot ? [join(lockedDir, 'inside')] : []),
        ], { homeDir, rayHome, dshHome, platform })

        expect(filtered).toEqual([extraAllowed])
      }
    } finally {
      if (isNonRoot) {
        chmodSync(lockedDir, 0o755)
      }
    }
  })

  test('probeLinuxBwrapUsernsSync fails closed when bwrap path is missing', () => {
    if (process.platform !== 'linux') return
    const missing = probeLinuxBwrapUsernsSync('/nonexistent/bwrap', { noCache: true })
    expect(missing.available).toBe(false)
    expect(missing.usernsSupported).toBe(false)
    expect(missing.reason).toBe('bwrap-not-executable')
    expect(missing.remediation).toContain('kernel.unprivileged_userns_clone')
  })
})
