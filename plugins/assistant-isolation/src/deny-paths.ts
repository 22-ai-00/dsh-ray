import { getRayProtectedPaths } from '@dsh-ray/assistant-growth-contract'
import type { Context } from '@deepseek-ai/cordis'
import { lstatSync, readdirSync, readlinkSync, realpathSync, type Dirent } from 'node:fs'
import { createRequire } from 'node:module'
import { homedir } from 'node:os'
import { dirname, isAbsolute, join, posix, resolve, win32 } from 'node:path'
import { canonicalAbsolutePath, isPathWithinOrEqual } from './fs-ownership.js'

const require = createRequire(import.meta.url)

const SENSITIVE_SCAN_FILENAME_RE = /\.(?:sqlite|sqlite3|db|seal\.key|intake-seal\.key|secret|key|pem|p12|pfx)$|\.sqlite\.[a-z0-9._-]+$|^\.env(?:\.|$)|^holdout\.seed$/iu

const RAY_CORE_PROTECTED_RELPATHS: readonly string[] = [
  'self',
  'self/autobiography.jsonl',
  'self/self-model.json',
  'life-stream',
  'episodes',
  'episodes/episodes.sqlite',
  'ideas',
  'ideas/ideas.sqlite',
  'reflections',
  'manifest.json',
  'plugins/hotplug.sqlite',
  'plugins/artifacts',
]

const RAY_STATE_DB_RELPATHS: readonly string[] = [
  'state/tickets.sqlite',
  'state/plugins',
  'state/assistant-verifier/verification.sqlite',
  'state/assistant-verifier/hotplug-admission.ed25519.key',
  'state/assistant-verifier/creation-reviews.sqlite',
  'state/assistant-verifier/source-reviews.sqlite',
  'state/assistant-verifier/memory-reviews.sqlite',
  'state/assistant-verifier/revision-reviews.sqlite',
  'state/assistant-verifier/revision-regressions.sqlite',
  'state/assistant-policy/policy.sqlite',
  'state/personal-memory/memory.sqlite',
  'state/personal-wiki/state.sqlite',
  'state/assistant-delivery/state.sqlite',
  'state/assistant-work-items/state.sqlite',
  'state/assistant-work-items/state.sqlite.intake-seal.key',
  'state/assistant-actions/state.sqlite',
  'state/assistant-actions/ledger.sqlite',
  'state/assistant-isolation/ledger.sqlite',
  'state/credentials-keychain/ledger.sqlite',
  'state/assistant-automations/state.sqlite',
  'state/assistant-association/state.sqlite',
  'state/assistant-evaluation/evaluation.sqlite',
  'state/assistant-evolution/evolution.sqlite',
  'state/assistant-goals/goals.sqlite',
  'state/assistant-growth-driver/usage.sqlite',
  'state/assistant-growth-experiments/growth.sqlite',
  'state/assistant-memory-learning/learning.sqlite',
  'state/assistant-proactive/state.sqlite',
  'state/assistant-recovery/recovery.sqlite',
  'state/assistant-skills/skills.sqlite',
  'state/assistant-dreaming/state.sqlite',
  'state/event-triggers/state.sqlite',
  'state/preference-learning/preferences.sqlite',
  'state/plugin-control-plane/control.sqlite',
  'state/plugin-control-plane/creation-adoptions.sqlite',
  'state/plugin-control-plane/revision-adoptions.sqlite',
]

const DSH_HOME_PROTECTED_RELPATHS: readonly string[] = [
  '.credentials.yaml',
  '.dsh-ray-host.json',
  '.dsh-ray-upgrade-backups',
  'credentials-keychain',
  'credentials-keychain/ledger.sqlite',
  'rsi-authorities',
  'rsi-coordinators',
  'assistant-policy/policy.sqlite',
  'assistant-verifier/verification.sqlite',
  'assistant-verifier/creation-reviews.sqlite',
  'assistant-verifier/source-reviews.sqlite',
  'personal-memory/memory.sqlite',
  'personal-wiki/state.sqlite',
  'assistant-delivery/state.sqlite',
  'state/control-plane/control.sqlite',
  'state/control-plane/creation-adoptions.sqlite',
  'state/control-plane/revision-adoptions.sqlite',
]

export interface PathResolveCache {
  readonly resolved: Map<string, string | undefined>
  readonly existingReal: Map<string, string>
  readonly missing: Set<string>
  readonly entryKind: Map<string, 'dir' | 'file'>
  readonly dirEntries: Map<string, readonly string[]>
}

export function createPathResolveCache(): PathResolveCache {
  return {
    resolved: new Map(),
    existingReal: new Map(),
    missing: new Set(),
    entryKind: new Map(),
    dirEntries: new Map(),
  }
}

export interface ResolveUnifiedDenyPathsInput {
  readonly rayHome?: string
  readonly dshHome?: string
  readonly homeDir?: string
  readonly codexHome?: string
  readonly xdgRuntimeDir?: string
  readonly uid?: number
  readonly platform?: NodeJS.Platform
  readonly ctx?: Context
  readonly extraDenyPaths?: readonly string[]
  readonly excludePaths?: readonly string[]
  readonly writableRoots?: readonly string[]
  readonly env?: NodeJS.ProcessEnv
  readonly resolveCache?: PathResolveCache
}

export interface UnifiedDenyPathsResult {
  readonly denyPaths: readonly string[]
  readonly readOnlyInstallPaths: readonly string[]
  readonly summary: {
    readonly rayHome?: string
    readonly dshHome: string
    readonly totalDenyPaths: number
    readonly extractedKeyPaths: readonly string[]
  }
}

const ISOLATION_MAX_SYMLINK_DEPTH = 16

function isIsolationMissingPathErrno(error: unknown): boolean {
  const code = (error as NodeJS.ErrnoException | undefined)?.code
  return code === 'ENOENT' || code === 'ENOTDIR'
}

function isolationSymlinkVisitKey(cursor: string): string {
  try {
    return posix.join(realpathSync(posix.dirname(cursor)), posix.basename(cursor))
  } catch {
    return cursor
  }
}

export function resolvePathAllowMissingLeafStrict(
  target: string,
  platform: NodeJS.Platform = process.platform,
  depth = 0,
  visited: Set<string> = new Set(),
  cache?: PathResolveCache,
): string | undefined {
  if (platform === 'win32' || process.platform === 'win32') return target
  if (depth > ISOLATION_MAX_SYMLINK_DEPTH) return undefined
  const resolved = posix.resolve(target)
  const useTopCache = cache !== undefined && depth === 0 && visited.size === 0
  if (useTopCache && cache.resolved.has(resolved)) {
    return cache.resolved.get(resolved)
  }
  const cacheResult = (value: string | undefined): string | undefined => {
    if (useTopCache) cache.resolved.set(resolved, value)
    return value
  }
  let cursor = resolved
  const suffix: string[] = []
  for (;;) {
    if (cache !== undefined) {
      const cachedReal = cache.existingReal.get(cursor)
      if (cachedReal !== undefined) {
        return cacheResult(suffix.length === 0 ? cachedReal : posix.join(cachedReal, ...suffix))
      }
      if (cache.missing.has(cursor)) {
        const parent = posix.dirname(cursor)
        if (parent === cursor) return cacheResult(undefined)
        suffix.unshift(posix.basename(cursor))
        cursor = parent
        continue
      }
      const parentOfCursor = posix.dirname(cursor)
      if (parentOfCursor !== cursor && cache.missing.has(parentOfCursor)) {
        cache.missing.add(cursor)
        suffix.unshift(posix.basename(cursor))
        cursor = parentOfCursor
        continue
      }
    }
    try {
      const info = lstatSync(cursor)
      if (info.isSymbolicLink()) {
        try {
          const canon = realpathSync(cursor)
          cache?.existingReal.set(cursor, canon)
          return cacheResult(suffix.length === 0 ? canon : posix.join(canon, ...suffix))
        } catch (realError) {
          if (!isIsolationMissingPathErrno(realError)) {
            return cacheResult(undefined)
          }
          const visitKey = isolationSymlinkVisitKey(cursor)
          if (visited.has(cursor) || visited.has(visitKey)) {
            return cacheResult(undefined)
          }
          let linkTarget: string
          try {
            linkTarget = readlinkSync(cursor)
          } catch {
            return cacheResult(undefined)
          }
          const nextVisited = new Set(visited)
          nextVisited.add(cursor)
          nextVisited.add(visitKey)
          const resolvedTarget = linkTarget.startsWith('/')
            ? linkTarget
            : posix.resolve(posix.dirname(cursor), linkTarget)
          const fullTarget = suffix.length === 0 ? resolvedTarget : posix.join(resolvedTarget, ...suffix)
          return cacheResult(resolvePathAllowMissingLeafStrict(fullTarget, platform, depth + 1, nextVisited, cache))
        }
      }
      const canon = realpathSync(cursor)
      cache?.existingReal.set(cursor, canon)
      if (cache !== undefined && (info.isDirectory() || info.isFile())) {
        cache.entryKind.set(canon, info.isDirectory() ? 'dir' : 'file')
      }
      return cacheResult(suffix.length === 0 ? canon : posix.join(canon, ...suffix))
    } catch (error) {
      if (!isIsolationMissingPathErrno(error)) {
        return cacheResult(undefined)
      }
      cache?.missing.add(cursor)
      const parent = posix.dirname(cursor)
      if (parent === cursor) return cacheResult(undefined)
      suffix.unshift(posix.basename(cursor))
      cursor = parent
    }
  }
}

export function resolvePathAllowMissingLeaf(
  target: string,
  platform: NodeJS.Platform = process.platform,
  depth = 0,
  cache?: PathResolveCache,
): string {
  return resolvePathAllowMissingLeafStrict(target, platform, depth, undefined, cache) ?? target
}

function addWithSqliteSidecars(
  out: Set<string>,
  candidate: string,
  platform: NodeJS.Platform,
  cache?: PathResolveCache,
): void {
  if (!canonicalAbsolutePath(candidate, platform)) return
  out.add(candidate)
  const lower = candidate.toLowerCase()
  if (lower.endsWith('.sqlite') || lower.endsWith('.sqlite3') || lower.endsWith('.db')) {
    out.add(`${candidate}-wal`)
    out.add(`${candidate}-shm`)
    out.add(`${candidate}-journal`)
  }
  const resolved = resolvePathAllowMissingLeaf(candidate, platform, 0, cache)
  if (resolved !== candidate && canonicalAbsolutePath(resolved, platform)) {
    out.add(resolved)
    const resolvedLower = resolved.toLowerCase()
    if (resolvedLower.endsWith('.sqlite') || resolvedLower.endsWith('.sqlite3') || resolvedLower.endsWith('.db')) {
      out.add(`${resolved}-wal`)
      out.add(`${resolved}-shm`)
      out.add(`${resolved}-journal`)
    }
  }
}

function scanSensitiveFiles(
  rootDir: string,
  out: Set<string>,
  platform: NodeJS.Platform,
  maxDepth: number,
  skipDirNames: ReadonlySet<string>,
  depth = 0,
  visitedDirs = new Set<string>(),
  cache?: PathResolveCache,
  realRootDir?: string,
  discovered?: string[],
): void {
  if (depth > maxDepth) return
  let resolvedRoot = realRootDir
  if (depth === 0) {
    try {
      resolvedRoot = realpathSync(rootDir)
      cache?.existingReal.set(posix.resolve(rootDir), resolvedRoot)
      visitedDirs.add(resolvedRoot)
    } catch {
      resolvedRoot = undefined
      visitedDirs.add(rootDir)
    }
  }
  let entries: Dirent[]
  try {
    entries = readdirSync(rootDir, { withFileTypes: true })
  } catch {
    return
  }
  const entryNames = new Set<string>()
  for (const entry of entries) entryNames.add(entry.name)
  if (platform !== 'win32' && resolvedRoot !== undefined && cache !== undefined) {
    cache.dirEntries.set(resolvedRoot, [...entryNames])
  }
  for (const entry of entries) {
    const full = join(rootDir, entry.name)
    if (entry.isSymbolicLink()) {
      if (SENSITIVE_SCAN_FILENAME_RE.test(entry.name)) {
        addWithSqliteSidecars(out, full, platform, cache)
        discovered?.push(full)
      } else {
        const target = resolvePathAllowMissingLeaf(full, platform, 0, cache)
        const targetBase = platform === 'win32' ? win32.basename(target) : posix.basename(target)
        try {
          const tInfo = lstatSync(target)
          if (tInfo.isFile() && SENSITIVE_SCAN_FILENAME_RE.test(targetBase)) {
            addWithSqliteSidecars(out, full, platform, cache)
            discovered?.push(full)
          } else if (tInfo.isDirectory() && !skipDirNames.has(entry.name) && !skipDirNames.has(targetBase)) {
            let realDir = target
            try {
              realDir = realpathSync(target)
              cache?.existingReal.set(posix.resolve(target), realDir)
            } catch {
              // Keep resolved target if realpath fails.
            }
            if (!visitedDirs.has(realDir)) {
              visitedDirs.add(realDir)
              scanSensitiveFiles(full, out, platform, maxDepth, skipDirNames, depth + 1, visitedDirs, cache, realDir, discovered)
            }
          }
        } catch {
          // Dangling symlink not matching sensitive filename pattern.
        }
      }
      continue
    }
    if (entry.isDirectory()) {
      if (skipDirNames.has(entry.name)) continue
      const realDir = resolvedRoot !== undefined ? join(resolvedRoot, entry.name) : undefined
      if (platform !== 'win32' && realDir !== undefined) {
        cache?.existingReal.set(posix.resolve(full), realDir)
        cache?.entryKind.set(realDir, 'dir')
      }
      const visitKey = realDir ?? full
      if (visitedDirs.has(visitKey)) continue
      visitedDirs.add(visitKey)
      scanSensitiveFiles(full, out, platform, maxDepth, skipDirNames, depth + 1, visitedDirs, cache, realDir, discovered)
      continue
    }
    if (entry.isFile() && SENSITIVE_SCAN_FILENAME_RE.test(entry.name)) {
      if (platform !== 'win32' && resolvedRoot !== undefined) {
        const realFull = join(resolvedRoot, entry.name)
        const resolvedFull = posix.resolve(full)
        cache?.existingReal.set(resolvedFull, realFull)
        cache?.entryKind.set(realFull, 'file')
        const lowerName = entry.name.toLowerCase()
        if (cache !== undefined && (lowerName.endsWith('.sqlite') || lowerName.endsWith('.sqlite3') || lowerName.endsWith('.db'))) {
          for (const suffix of ['-wal', '-shm', '-journal']) {
            const sidecarName = `${entry.name}${suffix}`
            const logicalSidecar = `${resolvedFull}${suffix}`
            const realSidecar = `${realFull}${suffix}`
            if (!entryNames.has(sidecarName)) {
              cache.missing.add(logicalSidecar)
              cache.missing.add(realSidecar)
              cache.resolved.set(logicalSidecar, realSidecar)
              cache.resolved.set(realSidecar, realSidecar)
            }
          }
        }
      }
      addWithSqliteSidecars(out, full, platform, cache)
      discovered?.push(full)
    }
  }
}

function addProfileConfigDenyPaths(
  dshHome: string,
  out: Set<string>,
  platform: NodeJS.Platform,
  cache?: PathResolveCache,
  discovered?: string[],
): void {
  const pathApi = platform === 'win32' ? win32 : posix
  const profilesDir = pathApi.join(dshHome, 'profiles')
  let profileEntries: Dirent[]
  try {
    profileEntries = readdirSync(profilesDir, { withFileTypes: true })
  } catch {
    return
  }
  const fixedConfigFiles = ['cordis.yml', 'cordis.patch.yml', 'settings.json']
  for (const entry of profileEntries) {
    if (entry.name.startsWith('.')) continue
    const profileDir = pathApi.join(profilesDir, entry.name)
    let isDir = entry.isDirectory()
    if (entry.isSymbolicLink()) {
      try {
        isDir = lstatSync(realpathSync(profileDir)).isDirectory()
      } catch {
        isDir = false
      }
    }
    if (!isDir) continue
    for (const file of fixedConfigFiles) {
      const target = pathApi.join(profileDir, file)
      addWithSqliteSidecars(out, target, platform, cache)
      discovered?.push(target)
    }
    try {
      for (const child of readdirSync(profileDir, { withFileTypes: true })) {
        if (child.name.startsWith('cordis.patch.yml.')) {
          const target = pathApi.join(profileDir, child.name)
          addWithSqliteSidecars(out, target, platform, cache)
          discovered?.push(target)
        }
      }
    } catch {
      // Ignore unreadable profile directory.
    }
  }
}

function pathCompareKey(target: string, platform: NodeJS.Platform): string {
  if (platform === 'win32') {
    return win32.resolve(target).toLowerCase()
  }
  return target
}

function addLarkBusinessDenyPaths(
  dshHome: string,
  out: Set<string>,
  excludeSet: ReadonlySet<string>,
  platform: NodeJS.Platform,
  cache?: PathResolveCache,
): void {
  const pathApi = platform === 'win32' ? win32 : posix
  const lbRoot = pathApi.join(dshHome, 'lark-business')
  const realLbRoot = resolvePathAllowMissingLeafStrict(lbRoot, platform, 0, undefined, cache)
  const excludeCompareSet = new Set([...excludeSet].map(p => pathCompareKey(p, platform)))
  const hasExcludedInsideLb = [...excludeSet].some(ex =>
    (pathCompareKey(ex, platform) !== pathCompareKey(lbRoot, platform) && isPathWithinOrEqual(ex, lbRoot, platform))
    || (realLbRoot !== undefined
      && pathCompareKey(ex, platform) !== pathCompareKey(realLbRoot, platform)
      && isPathWithinOrEqual(ex, realLbRoot, platform)),
  )
  const crossPlatformWin32 = (platform === 'win32') !== (process.platform === 'win32')
  if (!hasExcludedInsideLb || crossPlatformWin32) {
    addWithSqliteSidecars(out, lbRoot, platform, cache)
    return
  }
  const isExcludedDescendant = (candidate: string): boolean => {
    const resolved = resolvePathAllowMissingLeaf(candidate, platform, 0, cache)
    for (const ex of excludeSet) {
      if (isPathWithinOrEqual(ex, candidate, platform) || isPathWithinOrEqual(ex, resolved, platform)) {
        return true
      }
    }
    return false
  }
  try {
    const rootStat = lstatSync(lbRoot)
    if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
      addWithSqliteSidecars(out, lbRoot, platform, cache)
      return
    }
    for (const idEntry of readdirSync(lbRoot, { withFileTypes: true })) {
      const idPath = pathApi.join(lbRoot, idEntry.name)
      if (idEntry.isSymbolicLink() || !idEntry.isDirectory() || !isExcludedDescendant(idPath)) {
        addWithSqliteSidecars(out, idPath, platform, cache)
        continue
      }
      for (const subEntry of readdirSync(idPath, { withFileTypes: true })) {
        const subPath = pathApi.join(idPath, subEntry.name)
        if (subEntry.isSymbolicLink() || !subEntry.isDirectory() || !isExcludedDescendant(subPath)) {
          addWithSqliteSidecars(out, subPath, platform, cache)
          continue
        }
        for (const leafEntry of readdirSync(subPath, { withFileTypes: true })) {
          const leafPath = pathApi.join(subPath, leafEntry.name)
          const resolvedLeaf = resolvePathAllowMissingLeaf(leafPath, platform, 0, cache)
          if (
            leafEntry.isSymbolicLink()
            || !leafEntry.isDirectory()
            || (
              !excludeCompareSet.has(pathCompareKey(leafPath, platform))
              && !excludeCompareSet.has(pathCompareKey(resolvedLeaf, platform))
            )
          ) {
            addWithSqliteSidecars(out, leafPath, platform, cache)
          }
        }
      }
    }
  } catch {
    addWithSqliteSidecars(out, lbRoot, platform, cache)
  }
}

const CORDIS_SKIP_RECORD_KEYS = new Set([
  'ctx',
  'root',
  'fiber',
  'parent',
  'scope',
  'caller',
  'services',
  'disposables',
  'registry',
  'loader',
  'agents',
  'sessions',
  'tools',
  'llm',
  'logger',
  'events',
])

const CORDIS_ORIGINAL_SYM = Symbol.for('cordis.original')

const RAY_STATE_SCAN_SKIP_DIRS: ReadonlySet<string> = new Set([
  'work',
  'plugins',
  'runs',
  'tmp',
  'node_modules',
  '.git',
])

const RAY_KEYCHAIN_SCAN_SKIP_DIRS: ReadonlySet<string> = new Set([
  'node_modules',
  '.git',
])

const RAY_PLUGINS_SCAN_SKIP_DIRS: ReadonlySet<string> = new Set([
  'sources',
  'artifacts',
  'node_modules',
  '.git',
])

const DSH_HOME_SCAN_SKIP_DIRS: ReadonlySet<string> = new Set([
  'assistant-workspace',
  'profiles',
  'node_modules',
  '.git',
  'tmp',
  'workspaces',
  'lark-business',
  '.dsh-ray-upgrade-backups',
  'rsi-coordinators',
  'rsi-authorities',
  'credentials-keychain',
  'runs',
  'sessions',
])

function isSkippableBuiltinObject(value: object, depth: number): boolean {
  if (
    value instanceof Map
    || value instanceof Set
    || value instanceof WeakMap
    || value instanceof WeakSet
    || value instanceof RegExp
    || value instanceof Date
    || value instanceof Promise
    || value instanceof Error
    || Buffer.isBuffer(value)
    || ArrayBuffer.isView(value)
  ) {
    return true
  }
  // Skip nested Cordis Context/Service/Fiber/DatabaseSync graph objects while still
  // allowing depth === 0 root service inspection and plain config objects/arrays
  // (including `children: [...]` and `runtime: { stateRoot: ... }`).
  if (depth > 0 && !Array.isArray(value)) {
    const rec = value as Record<PropertyKey, unknown>
    if (CORDIS_ORIGINAL_SYM in rec) return true
    if (typeof rec['inject'] === 'function' && typeof rec['on'] === 'function') return true
    const ctorName = (value as { constructor?: { name?: string } }).constructor?.name
    if (ctorName === 'DatabaseSync' || ctorName === 'Fiber' || ctorName === 'Context') return true
  }
  return false
}

function collectKeyPathsFromRecord(
  value: unknown,
  out: Set<string>,
  platform: NodeJS.Platform,
  depth = 0,
  visited: WeakSet<object> = new WeakSet(),
): void {
  if (depth > 5 || value === null || value === undefined || typeof value !== 'object') return
  if (isSkippableBuiltinObject(value, depth) || visited.has(value)) return
  visited.add(value)
  if (Array.isArray(value)) {
    for (const item of value) collectKeyPathsFromRecord(item, out, platform, depth + 1, visited)
    return
  }
  const record = value as Record<string, unknown>
  for (const [key, child] of Object.entries(record)) {
    if (CORDIS_SKIP_RECORD_KEYS.has(key)) continue
    if (typeof child === 'string' && canonicalAbsolutePath(child, platform)) {
      if (
        key === 'clientSigningKeyPath'
        || key === 'brokerPublicKeyPath'
        || key === 'actionSocketPath'
        || key === 'keyPath'
        || key === 'privateKeyPath'
        || key === 'decisionRoot'
        || key === 'databasePath'
        || key === 'stateRoot'
        || key.endsWith('KeyPath')
        || key.endsWith('SocketPath')
      ) {
        out.add(child)
      }
    } else if (child !== null && typeof child === 'object') {
      collectKeyPathsFromRecord(child, out, platform, depth + 1, visited)
    }
  }
}

function extractCordisConfiguredPaths(ctx: Context | undefined, platform: NodeJS.Platform): string[] {
  if (!ctx) return []
  const extracted = new Set<string>()
  const visited = new WeakSet<object>()
  const tryInspectService = (name: string): void => {
    try {
      const svc = (ctx as { get?: (key: string) => unknown }).get?.(name) as Record<string, unknown> | undefined
      if (!svc || typeof svc !== 'object') return
      collectKeyPathsFromRecord(svc, extracted, platform, 0, visited)
      const cfg = svc.config
      if (cfg && typeof cfg === 'object') {
        collectKeyPathsFromRecord(cfg, extracted, platform, 0, visited)
      }
    } catch {
      // Ignore unavailable/disposed service reads.
    }
  }
  for (const svcName of [
    'assistantActions',
    'assistantVerifier',
    'pluginControlPlane',
    'assistantPolicy',
    'assistantIsolation',
    'credentialsKeychain',
  ]) {
    tryInspectService(svcName)
  }
  try {
    const loader = (ctx as { get?: (key: string) => unknown }).get?.('loader') as {
      config?: unknown
      entries?: () => Iterable<unknown>
    } | undefined
    if (loader) {
      if (loader.config) collectKeyPathsFromRecord(loader.config, extracted, platform, 0, visited)
      if (typeof loader.entries === 'function') {
        for (const entry of loader.entries()) {
          if (entry && typeof entry === 'object' && !Array.isArray(entry)) {
            const rec = entry as Record<string, unknown>
            // Live Cordis Entry objects carry cyclic `ctx`/`parent`/`subtree`; inspect
            // their `options`/`config` directly when present, otherwise inspect the record.
            if ('options' in rec && ('ctx' in rec || 'parent' in rec || 'subtree' in rec)) {
              if (rec['options']) collectKeyPathsFromRecord(rec['options'], extracted, platform, 0, visited)
              if (rec['config']) collectKeyPathsFromRecord(rec['config'], extracted, platform, 0, visited)
              continue
            }
          }
          collectKeyPathsFromRecord(entry, extracted, platform, 0, visited)
        }
      }
    }
  } catch {
    // Ignore loader inspection errors.
  }
  return [...extracted]
}

export function resolveDshHomeDir(
  explicitDshHome?: string,
  homeDir = homedir(),
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): string {
  const pathApi = platform === 'win32' ? win32 : posix
  if (explicitDshHome && canonicalAbsolutePath(explicitDshHome, platform)) {
    return explicitDshHome
  }
  const envDsh = env['DSH_HOME']?.trim()
  if (envDsh && canonicalAbsolutePath(envDsh, platform)) {
    return envDsh
  }
  return pathApi.join(homeDir, '.dsh')
}

const staticReadOnlyInstallRootsCache = new Map<NodeJS.Platform, readonly string[]>()

function getStaticReadOnlyInstallRoots(platform: NodeJS.Platform): readonly string[] {
  const cached = staticReadOnlyInstallRootsCache.get(platform)
  if (cached !== undefined) return cached
  const roots = new Set<string>()
  const addInstallCandidate = (candidate: string): void => {
    if (!canonicalAbsolutePath(candidate, platform)) return
    roots.add(resolvePathAllowMissingLeaf(candidate, platform))
  }
  try {
    const execReal = realpathSync(process.execPath)
    const binDir = dirname(execReal)
    addInstallCandidate(binDir)
    if (posix.basename(binDir) === 'bin') {
      addInstallCandidate(dirname(binDir))
    }
  } catch {
    // Ignore execPath resolution failure.
  }
  for (const pkg of ['@deepseek-ai/cordis/package.json', '@dsh-ray/assistant-growth-contract/package.json']) {
    try {
      const pkgPath = realpathSync(require.resolve(pkg))
      let cur = dirname(pkgPath)
      for (let i = 0; i < 6; i += 1) {
        const base = posix.basename(cur)
        if (base === 'node_modules' || base === '.pnpm') {
          addInstallCandidate(cur)
          if (base === '.pnpm') break
        }
        const parent = dirname(cur)
        if (parent === cur) break
        cur = parent
      }
    } catch {
      // Ignore unresolvable optional packages.
    }
  }
  const frozen = Object.freeze([...roots].sort((a, b) => a.length - b.length || a.localeCompare(b)))
  staticReadOnlyInstallRootsCache.set(platform, frozen)
  return frozen
}

export function resolveReadOnlyInstallPaths(
  writableRoots: readonly string[] = [],
  platform: NodeJS.Platform = process.platform,
): readonly string[] {
  if (platform === 'win32') return Object.freeze([])
  const staticRoots = getStaticReadOnlyInstallRoots(platform)
  if (writableRoots.length === 0) return staticRoots
  // Keep editable developer checkouts writable when explicitly registered as a workspace.
  const filtered = staticRoots.filter(
    resolved => !writableRoots.some(w => isPathWithinOrEqual(w, resolved, platform) || isPathWithinOrEqual(resolved, w, platform)),
  )
  return Object.freeze(filtered)
}

export function resolveUnifiedDenyPaths(
  input: ResolveUnifiedDenyPathsInput = {},
): UnifiedDenyPathsResult {
  const env = input.env ?? process.env
  const platform = input.platform ?? process.platform
  const pathApi = platform === 'win32' ? win32 : posix
  const homeDir = input.homeDir ?? homedir()
  const dshHome = resolveDshHomeDir(input.dshHome, homeDir, env, platform)
  const fallbackDshHome = pathApi.join(homeDir, '.dsh')
  const codexHome = input.codexHome ?? (
    env['CODEX_HOME'] && canonicalAbsolutePath(env['CODEX_HOME'], platform)
      ? env['CODEX_HOME']
      : pathApi.join(homeDir, '.codex')
  )
  const uid = input.uid ?? (platform === 'win32' ? undefined : process.getuid?.())
  const xdgRuntimeDir = input.xdgRuntimeDir ?? (
    env['XDG_RUNTIME_DIR'] && canonicalAbsolutePath(env['XDG_RUNTIME_DIR'], platform)
      ? env['XDG_RUNTIME_DIR']
      : undefined
  )
  const resolveCache = input.resolveCache ?? createPathResolveCache()

  const denySet = new Set<string>()
  const excludeSet = new Set<string>()
  for (const p of input.excludePaths ?? []) {
    addWithSqliteSidecars(excludeSet, p, platform, resolveCache)
  }

  // 1. Ray Home paths (when rayHome is present)
  if (input.rayHome && canonicalAbsolutePath(input.rayHome, platform)) {
    const rayHome = input.rayHome
    if (platform === process.platform && isAbsolute(rayHome)) {
      for (const p of getRayProtectedPaths(rayHome)) {
        addWithSqliteSidecars(denySet, p, platform, resolveCache)
      }
    } else {
      for (const sub of ['kernel', 'energy', 'credentials', 'credentials-keychain']) {
        addWithSqliteSidecars(denySet, pathApi.join(rayHome, sub), platform, resolveCache)
      }
    }
    for (const rel of RAY_CORE_PROTECTED_RELPATHS) {
      addWithSqliteSidecars(denySet, pathApi.join(rayHome, ...rel.split('/')), platform, resolveCache)
    }
    for (const rel of RAY_STATE_DB_RELPATHS) {
      addWithSqliteSidecars(denySet, pathApi.join(rayHome, ...rel.split('/')), platform, resolveCache)
    }
    if (platform === process.platform) {
      scanSensitiveFiles(
        pathApi.join(rayHome, 'state'),
        denySet,
        platform,
        2,
        RAY_STATE_SCAN_SKIP_DIRS,
        0,
        new Set(),
        resolveCache,
      )
      scanSensitiveFiles(
        pathApi.join(rayHome, 'credentials-keychain'),
        denySet,
        platform,
        2,
        RAY_KEYCHAIN_SCAN_SKIP_DIRS,
        0,
        new Set(),
        resolveCache,
      )
      scanSensitiveFiles(
        pathApi.join(rayHome, 'plugins'),
        denySet,
        platform,
        2,
        RAY_PLUGINS_SCAN_SKIP_DIRS,
        0,
        new Set(),
        resolveCache,
      )
    }
  }

  // 2. $DSH_HOME secrets, keys, and legacy DBs
  const dshHomes = dshHome === fallbackDshHome ? [dshHome] : [dshHome, fallbackDshHome]
  const scannedDshByRealRoot = new Map<string, readonly string[]>()
  for (const dh of dshHomes) {
    if (!canonicalAbsolutePath(dh, platform)) continue
    for (const rel of DSH_HOME_PROTECTED_RELPATHS) {
      addWithSqliteSidecars(denySet, pathApi.join(dh, ...rel.split('/')), platform, resolveCache)
    }
    if (platform === process.platform) {
      const realDh = resolvePathAllowMissingLeaf(dh, platform, 0, resolveCache)
      const cachedRels = scannedDshByRealRoot.get(realDh)
      if (cachedRels !== undefined) {
        for (const rel of cachedRels) {
          addWithSqliteSidecars(denySet, pathApi.join(dh, rel), platform, resolveCache)
        }
      } else {
        const discovered: string[] = []
        const topLevelSkipDirs = new Set(DSH_HOME_SCAN_SKIP_DIRS)
        try {
          for (const entry of readdirSync(dh, { withFileTypes: true })) {
            if (entry.name.startsWith('.rsi-')) {
              const rsiDir = pathApi.join(dh, entry.name)
              const rsiKey = pathApi.join(rsiDir, 'key')
              addWithSqliteSidecars(denySet, rsiDir, platform, resolveCache)
              addWithSqliteSidecars(denySet, rsiKey, platform, resolveCache)
              discovered.push(rsiDir, rsiKey)
              topLevelSkipDirs.add(entry.name)
            }
          }
        } catch {
          // $DSH_HOME may not exist yet; deterministic paths above still apply.
        }
        scanSensitiveFiles(
          dh,
          denySet,
          platform,
          3,
          topLevelSkipDirs,
          0,
          new Set(),
          resolveCache,
          undefined,
          discovered,
        )
        addProfileConfigDenyPaths(dh, denySet, platform, resolveCache, discovered)
        const rels: string[] = []
        for (const full of discovered) {
          const rel = pathApi.relative(dh, full)
          if (rel.length > 0 && !rel.startsWith('..') && !pathApi.isAbsolute(rel)) {
            rels.push(rel)
          }
        }
        scannedDshByRealRoot.set(realDh, rels)
      }
    }
    addLarkBusinessDenyPaths(dh, denySet, excludeSet, platform, resolveCache)
  }

  // 3. Static host/user paths (always enforced even if rayHome is false)
  addWithSqliteSidecars(denySet, pathApi.join(codexHome, 'auth.json'), platform, resolveCache)
  const defaultCodexAuth = pathApi.join(homeDir, '.codex', 'auth.json')
  addWithSqliteSidecars(denySet, defaultCodexAuth, platform, resolveCache)
  addWithSqliteSidecars(denySet, pathApi.join(homeDir, '.ssh'), platform, resolveCache)
  addWithSqliteSidecars(denySet, pathApi.join(homeDir, '.config', 'systemd', 'user'), platform, resolveCache)

  if (platform === 'linux') {
    if (typeof uid === 'number' && Number.isSafeInteger(uid) && uid >= 0) {
      addWithSqliteSidecars(denySet, `/run/user/${uid}/bus`, platform, resolveCache)
      addWithSqliteSidecars(denySet, `/run/user/${uid}/systemd`, platform, resolveCache)
    }
    if (xdgRuntimeDir) {
      addWithSqliteSidecars(denySet, pathApi.join(xdgRuntimeDir, 'bus'), platform, resolveCache)
      addWithSqliteSidecars(denySet, pathApi.join(xdgRuntimeDir, 'systemd'), platform, resolveCache)
    }
  }

  // 4. Cordis config-extracted Ed25519 keys & broker paths
  const extractedKeyPaths = extractCordisConfiguredPaths(input.ctx, platform)
  for (const p of extractedKeyPaths) {
    addWithSqliteSidecars(denySet, p, platform, resolveCache)
  }

  // 5. Caller extraDenyPaths
  for (const p of input.extraDenyPaths ?? []) {
    addWithSqliteSidecars(denySet, p, platform, resolveCache)
  }

  // 6. Selective excludePaths (e.g., target CLI's own auth file while keeping all other masks)
  if (excludeSet.size > 0) {
    for (const ex of excludeSet) {
      denySet.delete(ex)
    }
  }

  const denyPaths = Object.freeze([...denySet].sort((a, b) => a.length - b.length || (a < b ? -1 : a > b ? 1 : 0)))
  const readOnlyInstallPaths = resolveReadOnlyInstallPaths(input.writableRoots ?? [], platform)

  return {
    denyPaths,
    readOnlyInstallPaths,
    summary: {
      ...(input.rayHome ? { rayHome: resolve(input.rayHome) } : {}),
      dshHome,
      totalDenyPaths: denyPaths.length,
      extractedKeyPaths: Object.freeze(extractedKeyPaths.sort()),
    },
  }
}
