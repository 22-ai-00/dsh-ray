import { spawn, spawnSync } from 'node:child_process'
import { accessSync, chmodSync, closeSync, constants, existsSync, lstatSync, mkdirSync, mkdtempSync, openSync, realpathSync, rmSync, rmdirSync, unlinkSync, writeFileSync } from 'node:fs'
import { lstat, realpath } from 'node:fs/promises'
import { homedir, tmpdir } from 'node:os'
import { dirname, join, posix, win32 } from 'node:path'
import { resolvePathAllowMissingLeaf as resolveDenyPathAllowMissingLeaf } from './deny-paths.js'
import { buildSandboxEnvAllowlist } from './env-allowlist.js'
import { canonicalAbsolutePath, isPathWithinOrEqual, isPrivateDirectoryStats, matchesOwnerUid, safeWorkspaceTree, safeWorkspaceTreeSync } from './fs-ownership.js'
import {
  buildMacosSeatbeltCommandProfile,
  buildScrubbedMacosEnv,
  DEFAULT_MACOS_SANDBOX_EXEC,
  runMacosSeatbeltCommand,
  type MacosSeatbeltAdapter,
} from './macos-command.js'
import { resolveIsolationBackend, type IsolationBackend, type IsolationBackendConfig } from './platform.js'
import { probeLinuxBwrapUsernsSync, type LinuxBwrapUsernsProbeResult } from './probe.js'
import {
  buildScrubbedWindowsEnv,
  buildWindowsHostRunnerEnv,
  buildWindowsJobRunnerInvocation,
  buildWindowsJobSpec,
  DEFAULT_WINDOWS_POWERSHELL,
  runWindowsJobProcess,
  type WindowsIsolationTokenMode,
  type WindowsJobAdapter,
  type WindowsJobObjectLimits,
} from './windows-job.js'

export type IsolatedSubprocessNetworkMode = 'none' | 'outbound-https'

export interface IsolatedSubprocessLimits {
  readonly memoryMiB?: number
  readonly pidsLimit?: number
  readonly cpus?: number
}

export interface IsolatedSubprocessRequest {
  readonly command: string
  readonly args: readonly string[]
  readonly cwd: string
  readonly env: Readonly<Record<string, string>>
  readonly stdin?: string
  readonly maxStdinBytes?: number
  readonly maxStdoutBytes?: number
  readonly maxStderrBytes?: number
  readonly timeoutMs: number
  readonly killGraceMs?: number
  readonly network?: IsolatedSubprocessNetworkMode
  readonly readOnlyPaths?: readonly string[]
  readonly writablePaths?: readonly string[]
  readonly denyPaths?: readonly string[]
  readonly requireDenyPaths?: boolean
  readonly extraAllowedEnvKeys?: readonly string[]
  readonly fullHostAccess?: boolean
  readonly allowOwnedSharedCwd?: boolean
  readonly limits?: IsolatedSubprocessLimits
  readonly signal?: AbortSignal
}

export interface IsolatedSubprocessResult {
  readonly backend: IsolationBackend
  readonly sandboxed: boolean
  readonly status: 'succeeded' | 'failed' | 'timed-out' | 'cancelled' | 'output-limit'
  readonly exitCode: number | null
  readonly processSignal: NodeJS.Signals | null
  readonly stdout: string
  readonly stderr: string
  readonly reason?: string
}

export interface IsolatedSubprocessLimitsEnforced {
  readonly memoryMiB: boolean
  readonly pidsLimit: boolean
  readonly cpus: boolean
}

export interface IsolatedSubprocessPlan {
  readonly backend: IsolationBackend
  readonly platform: NodeJS.Platform
  readonly network: IsolatedSubprocessNetworkMode
  readonly executable: string
  readonly args: readonly string[]
  readonly cwd: string
  readonly env: Readonly<Record<string, string>>
  readonly readOnlyPaths: readonly string[]
  readonly writablePaths: readonly string[]
  readonly denyPaths?: readonly string[]
  readonly isolationTokenMode?: WindowsIsolationTokenMode
  readonly seatbeltProfile?: string
  readonly windowsJobLimits?: WindowsJobObjectLimits
  readonly limitsEnforced?: IsolatedSubprocessLimitsEnforced
  readonly cleanup?: () => void
}

export interface IsolatedSubprocessAdapter {
  readonly platform?: NodeJS.Platform
  readonly uid?: number
  readonly spawn?: typeof spawn
  readonly spawnSync?: typeof spawnSync
  readonly bwrapPath?: string
  readonly sandboxExecPath?: string
  readonly powershellPath?: string
  readonly verifyExecutable?: (path: string) => boolean
  readonly probeUserns?: (bwrapPath: string) => LinuxBwrapUsernsProbeResult
  readonly killProcessGroup?: (pid: number, signal: NodeJS.Signals) => void
  readonly macos?: MacosSeatbeltAdapter
  readonly windows?: WindowsJobAdapter
}

export interface IsolatedSubprocessPlanOptions {
  readonly backend?: IsolationBackendConfig
  readonly platform?: NodeJS.Platform
  readonly bwrapPath?: string
  readonly sandboxExecPath?: string
  readonly powershellPath?: string
  readonly maskDirPath?: string
  readonly maskFilePath?: string
  readonly skipMissingHostDenyPaths?: boolean
}

export const DEFAULT_BWRAP_PATH = '/usr/bin/bwrap'
const DEFAULT_MAX_STDIN_BYTES = 512 * 1024
const DEFAULT_MAX_STDOUT_BYTES = 2 * 1024 * 1024
const DEFAULT_MAX_STDERR_BYTES = 64 * 1024
const DEFAULT_KILL_GRACE_MS = 2_000
const LINUX_BASE_RO_BINDS = ['/usr', '/bin', '/lib', '/lib64']
const LINUX_NETWORK_RO_BINDS = ['/etc/resolv.conf', '/etc/hosts', '/etc/nsswitch.conf', '/etc/ssl', '/etc/ca-certificates']

const SQLITE_PATH_RE = /\.(?:sqlite|sqlite3|db)$/iu
const SQLITE_PATH_OR_SIDECAR_RE = /\.(?:sqlite|sqlite3|db)(?:-(?:wal|shm|journal))?$/iu

function decodeUtf8Strict(bytes: Buffer): string | undefined {
  try { return new TextDecoder('utf-8', { fatal: true }).decode(bytes) }
  catch { return undefined }
}

function defaultVerifyExecutable(path: string, platform: NodeJS.Platform): boolean {
  try {
    accessSync(path, platform === 'win32' ? constants.F_OK : constants.X_OK)
    return true
  } catch {
    return false
  }
}

function validateSubprocessRequest(request: IsolatedSubprocessRequest, targetPlatform: NodeJS.Platform, allowHostPaths: boolean): void {
  if (!request || typeof request !== 'object') throw new Error('assistant-isolation: invalid subprocess request')
  if (typeof request.command !== 'string' || request.command.length === 0 || request.command.includes('\0')) {
    throw new Error('assistant-isolation: subprocess command required')
  }
  if (!Array.isArray(request.args) || request.args.some(arg => typeof arg !== 'string' || arg.includes('\0'))) {
    throw new Error('assistant-isolation: invalid subprocess args')
  }
  const pathPlatform = allowHostPaths ? process.platform : targetPlatform
  if (!canonicalAbsolutePath(request.cwd, pathPlatform)) {
    throw new Error('assistant-isolation: canonical absolute subprocess cwd required')
  }
  if (!request.env || typeof request.env !== 'object' || Array.isArray(request.env)) {
    throw new Error('assistant-isolation: subprocess env object required')
  }
  if (!Number.isSafeInteger(request.timeoutMs) || request.timeoutMs < 1 || request.timeoutMs > 600_000) {
    throw new Error('assistant-isolation: invalid subprocess timeoutMs')
  }
  if (request.killGraceMs !== undefined && (!Number.isSafeInteger(request.killGraceMs) || request.killGraceMs < 1 || request.killGraceMs > 60_000)) {
    throw new Error('assistant-isolation: invalid subprocess killGraceMs')
  }
  const network = request.network ?? 'none'
  if (network !== 'none' && network !== 'outbound-https') {
    throw new Error('assistant-isolation: invalid subprocess network mode')
  }
  const maxStdinBytes = request.maxStdinBytes ?? DEFAULT_MAX_STDIN_BYTES
  if (request.stdin !== undefined && (typeof request.stdin !== 'string' || Buffer.byteLength(request.stdin, 'utf8') > maxStdinBytes)) {
    throw new Error('assistant-isolation: subprocess stdin exceeds limit')
  }
  if (request.limits !== undefined) {
    if (!request.limits || typeof request.limits !== 'object' || Array.isArray(request.limits)) {
      throw new Error('assistant-isolation: invalid subprocess limits')
    }
    if (request.limits.memoryMiB !== undefined && (typeof request.limits.memoryMiB !== 'number' || !Number.isFinite(request.limits.memoryMiB) || request.limits.memoryMiB < 0 || request.limits.memoryMiB > 65_536)) {
      throw new Error('assistant-isolation: invalid subprocess memoryMiB limit')
    }
    if (request.limits.pidsLimit !== undefined && (!Number.isSafeInteger(request.limits.pidsLimit) || request.limits.pidsLimit < 1 || request.limits.pidsLimit > 4096)) {
      throw new Error('assistant-isolation: invalid subprocess pidsLimit')
    }
    if (request.limits.cpus !== undefined && (typeof request.limits.cpus !== 'number' || !Number.isFinite(request.limits.cpus) || request.limits.cpus <= 0 || request.limits.cpus > 256)) {
      throw new Error('assistant-isolation: invalid subprocess cpus limit')
    }
  }
}

function sanitizeSubprocessEnv(
  env: Readonly<Record<string, string>>,
  cwd: string,
  network: IsolatedSubprocessNetworkMode,
  platform: NodeJS.Platform,
  readOnlyRoots?: readonly string[],
  fullHostAccess = false,
  extraAllowedEnvKeys?: readonly string[],
): Record<string, string> {
  if (platform === 'win32') {
    return buildScrubbedWindowsEnv({
      workspacePath: cwd,
      tmpPath: cwd,
      networkMode: network,
      env,
      ...(extraAllowedEnvKeys !== undefined ? { extraAllowedEnvKeys } : {}),
    })
  }
  if (platform === 'darwin') {
    return buildScrubbedMacosEnv({
      workspacePath: cwd,
      tmpPath: cwd,
      allowNetwork: network === 'outbound-https',
      ...(fullHostAccess ? { fullHostAccess: true } : {}),
      env,
      ...(readOnlyRoots !== undefined ? { readOnlyRoots } : {}),
      ...(extraAllowedEnvKeys !== undefined ? { extraAllowedEnvKeys } : {}),
    })
  }
  return buildSandboxEnvAllowlist({
    platform: 'linux',
    homeDir: cwd,
    tmpDir: cwd,
    pathMode: fullHostAccess ? 'host-runtime' : 'locked-minimal',
    allowNetwork: network === 'outbound-https',
    env,
    ...(extraAllowedEnvKeys !== undefined ? { extraAllowedEnvKeys } : {}),
  })
}

async function linuxPrivateDirOk(path: string, uid: number | undefined): Promise<boolean> {
  if (!canonicalAbsolutePath(path, 'linux')) return false
  try {
    if (await realpath(path) !== path) return false
    const info = await lstat(path)
    return isPrivateDirectoryStats(info, 'linux', uid, 0o700)
  } catch {
    return false
  }
}

async function linuxOwnedSharedDirOk(path: string, uid: number | undefined, allowAnyOwner: boolean): Promise<boolean> {
  if (!canonicalAbsolutePath(path, 'linux')) return false
  try {
    const resolved = await realpath(path)
    const info = await lstat(resolved)
    if (!info.isDirectory() || info.isSymbolicLink()) return false
    return allowAnyOwner || matchesOwnerUid(info.uid, 'linux', uid)
  } catch {
    return false
  }
}

function resolvePathAllowMissingLeaf(target: string, platform: NodeJS.Platform): string {
  return resolveDenyPathAllowMissingLeaf(target, platform)
}

function expandSubprocessDenyPaths(
  paths: readonly string[] | undefined,
  platform: NodeJS.Platform,
  resolveHostPaths: boolean,
): { expanded: string[]; explicitSet: Set<string> } {
  const normalized = normalizeExtraPaths(paths, platform, 'denyPath')
  const explicitSet = new Set<string>(normalized)
  const set = new Set<string>()
  const addWithSidecars = (p: string): void => {
    set.add(p)
    if (SQLITE_PATH_RE.test(p)) {
      set.add(`${p}-wal`)
      set.add(`${p}-shm`)
      set.add(`${p}-journal`)
    }
  }
  for (const entry of normalized) {
    addWithSidecars(entry)
    if (resolveHostPaths) {
      const resolved = resolvePathAllowMissingLeaf(entry, platform)
      if (canonicalAbsolutePath(resolved, platform)) {
        addWithSidecars(resolved)
      }
    }
  }
  const expanded = [...set].sort((a, b) => a.length - b.length || a.localeCompare(b))
  return { expanded, explicitSet }
}

function hasDenyPathConflict(
  cwd: string,
  command: string,
  writablePaths: readonly string[],
  fullHostAccess: boolean,
  denyPaths: readonly string[],
  platform: NodeJS.Platform,
  resolveHostPaths: boolean,
): boolean {
  if (denyPaths.length === 0) return false
  const candidates = [cwd, command, ...(fullHostAccess ? [] : writablePaths)]
  for (const candidate of candidates) {
    const resolvedCandidate = resolveHostPaths ? resolvePathAllowMissingLeaf(candidate, platform) : candidate
    for (const denied of denyPaths) {
      if (isPathWithinOrEqual(candidate, denied, platform) || isPathWithinOrEqual(resolvedCandidate, denied, platform)) {
        return true
      }
    }
  }
  return false
}

function findReadOnlyFallbackAncestor(
  missingPath: string,
  writableRoots: readonly string[],
  denyRoots: readonly string[],
  maskedDirs: readonly string[],
): string | undefined {
  let broadRoots: Set<string>
  {
    const rawBroad = [
      '/',
      '/tmp',
      '/var',
      '/home',
      '/Users',
      '/data00',
      '/etc',
      '/usr',
      '/opt',
      '/bin',
      '/lib',
      '/lib64',
      homedir(),
      tmpdir(),
    ]
    broadRoots = new Set<string>()
    for (const r of rawBroad) {
      broadRoots.add(r)
      broadRoots.add(resolvePathAllowMissingLeaf(r, 'linux'))
    }
  }
  let cursor = posix.dirname(missingPath)
  while (cursor && cursor !== '/' && cursor !== '.') {
    try {
      const info = lstatSync(cursor)
      if (info.isDirectory()) {
        const realAnc = realpathSync(cursor)
        if (broadRoots.has(cursor) || broadRoots.has(realAnc)) return undefined
        if (writableRoots.some(w => realAnc === w || cursor === w)) {
          return undefined
        }
        if (denyRoots.some(d => isPathWithinOrEqual(realAnc, d, 'linux') || isPathWithinOrEqual(cursor, d, 'linux'))) {
          return undefined
        }
        if (maskedDirs.some(dir => isPathWithinOrEqual(realAnc, dir, 'linux') || isPathWithinOrEqual(cursor, dir, 'linux'))) {
          return undefined
        }
        return realAnc
      }
    } catch {
      // Walk up until an existing ancestor directory is found.
    }
    const parent = posix.dirname(cursor)
    if (parent === cursor) break
    cursor = parent
  }
  return undefined
}

function looksLikeSubprocessProtectedDir(targetPath: string): boolean {
  const base = posix.basename(targetPath)
  return base === 'kernel'
    || base === 'energy'
    || base === 'credentials'
    || base === 'credentials-keychain'
    || base === 'self'
    || base === 'life-stream'
    || base === 'episodes'
    || base === 'ideas'
    || base === 'reflections'
    || base === 'artifacts'
    || base === 'rsi-authorities'
    || base === '.ssh'
    || base === 'systemd'
    || base.startsWith('.rsi-')
}

function normalizeExtraPaths(
  paths: readonly string[] | undefined,
  platform: NodeJS.Platform,
  label: string,
): string[] {
  if (!paths) return []
  const deduped = new Set<string>()
  for (const entry of paths) {
    if (!canonicalAbsolutePath(entry, platform)) {
      throw new Error(`assistant-isolation: canonical absolute ${label} path required`)
    }
    deduped.add(entry)
  }
  return [...deduped].sort((a, b) => a.length - b.length || a.localeCompare(b))
}

export function buildIsolatedSubprocessPlan(
  request: IsolatedSubprocessRequest,
  options: IsolatedSubprocessPlanOptions = {},
): IsolatedSubprocessPlan {
  const platform = options.platform ?? process.platform
  const backend = resolveIsolationBackend(options.backend ?? 'auto', platform)
  const expectedPlatform: NodeJS.Platform = backend === 'linux-native' ? 'linux' : backend === 'macos-seatbelt' ? 'darwin' : 'win32'
  if (platform !== expectedPlatform) {
    throw new Error(`assistant-isolation: backend ${backend} is incompatible with platform ${platform}`)
  }

  validateSubprocessRequest(request, expectedPlatform, false)
  const network: IsolatedSubprocessNetworkMode = request.network ?? 'none'
  const pathApi = expectedPlatform === 'win32' ? win32 : posix
  const commandDir = pathApi.dirname(request.command)
  const fullHostAccess = request.fullHostAccess === true
  const resolveHostPaths = process.platform === expectedPlatform
  const readOnlyPaths = normalizeExtraPaths(
    [commandDir, ...(request.readOnlyPaths ?? [])],
    expectedPlatform,
    'readOnly',
  )
  const writablePaths = normalizeExtraPaths(
    request.writablePaths && request.writablePaths.length > 0 ? request.writablePaths : [request.cwd],
    expectedPlatform,
    'writable',
  )
  const denyInfo = expandSubprocessDenyPaths(request.denyPaths, expectedPlatform, resolveHostPaths)
  if ((request.requireDenyPaths || fullHostAccess) && denyInfo.expanded.length === 0) {
    throw new Error('assistant-isolation: non-empty denyPaths required for isolated subprocess')
  }
  if (hasDenyPathConflict(request.cwd, request.command, writablePaths, fullHostAccess, denyInfo.expanded, expectedPlatform, resolveHostPaths)) {
    throw new Error('assistant-isolation: denied path conflicts with cwd, command, or writable paths')
  }

  if (backend === 'linux-native') {
    const env = sanitizeSubprocessEnv(request.env, request.cwd, network, expectedPlatform, undefined, fullHostAccess, request.extraAllowedEnvKeys)
    const bwrap = options.bwrapPath ?? DEFAULT_BWRAP_PATH
    const checkLocalFs = process.platform === 'linux'
    const baseBinds = fullHostAccess ? [] : LINUX_BASE_RO_BINDS.filter(dir => !checkLocalFs || existsSync(dir))
    const netBinds = !fullHostAccess && network === 'outbound-https'
      ? LINUX_NETWORK_RO_BINDS.filter(file => !checkLocalFs || existsSync(file))
      : []
    const extraRoBinds = fullHostAccess
      ? []
      : readOnlyPaths.filter(entry =>
        !baseBinds.some(base => isPathWithinOrEqual(entry, base, 'linux'))
        && !writablePaths.some(writable => isPathWithinOrEqual(entry, writable, 'linux')))
    const args: string[] = [
      '--unshare-user',
      '--unshare-ipc',
      '--unshare-pid',
      ...(network === 'none' ? ['--unshare-net'] : []),
      '--unshare-uts',
      '--unshare-cgroup-try',
      '--die-with-parent',
      '--new-session',
      '--clearenv',
    ]
    const chdirTarget = checkLocalFs && (fullHostAccess || request.allowOwnedSharedCwd)
      ? resolvePathAllowMissingLeaf(request.cwd, 'linux')
      : request.cwd
    if (fullHostAccess) {
      args.push('--ro-bind', '/', '/', '--proc', '/proc', '--dev', '/dev', '--tmpfs', '/dev/shm', '--tmpfs', '/tmp')
      if (
        chdirTarget !== '/tmp'
        && isPathWithinOrEqual(chdirTarget, '/tmp', 'linux')
        && !writablePaths.some(entry => isPathWithinOrEqual(chdirTarget, entry, 'linux'))
        && (!checkLocalFs || existsSync(chdirTarget))
      ) {
        args.push('--dir', chdirTarget, '--ro-bind', chdirTarget, chdirTarget)
      }
      for (const entry of writablePaths) {
        args.push('--dir', entry, '--bind', entry, entry)
      }
    } else {
      for (const dir of baseBinds) args.push('--ro-bind', dir, dir)
      if (checkLocalFs && existsSync('/etc/ld.so.cache')) args.push('--ro-bind', '/etc/ld.so.cache', '/etc/ld.so.cache')
      for (const entry of netBinds) args.push('--ro-bind', entry, entry)
      args.push('--proc', '/proc', '--dev', '/dev', '--tmpfs', '/dev/shm', '--tmpfs', '/tmp')
      for (const entry of extraRoBinds) args.push('--ro-bind', entry, entry)
      for (const entry of writablePaths) {
        args.push('--dir', entry, '--bind', entry, entry)
      }
    }
    const createdPlaceholders: Array<{ path: string; kind: 'file' | 'dir' }> = []
    if (denyInfo.expanded.length > 0) {
      const hasExplicitMaskDir = options.maskDirPath !== undefined
      const useTmpfsForDirMask = !hasExplicitMaskDir && (!checkLocalFs || !existsSync('/var/empty'))
      const maskDir = options.maskDirPath ?? '/var/empty'
      const maskFile = options.maskFilePath ?? '/dev/null'
      const maskedDirs: string[] = []
      const hostWritableRoots = [...new Set([
        ...writablePaths.map(w => (checkLocalFs ? resolvePathAllowMissingLeaf(w, 'linux') : w)),
        ...writablePaths,
      ])]
      const mountRoots = fullHostAccess
        ? ['/']
        : [...baseBinds, ...netBinds, ...extraRoBinds, ...writablePaths]
      const hasSymlinkBelowMountRoot = (targetPath: string): boolean => {
        const parent = posix.dirname(targetPath)
        const matchingRoot = mountRoots
          .filter(r => isPathWithinOrEqual(parent, r, 'linux'))
          .sort((a, b) => b.length - a.length)[0]
        let cursor = parent
        while (cursor && cursor !== '/' && cursor !== '.' && cursor !== matchingRoot) {
          try {
            if (lstatSync(cursor).isSymbolicLink()) return true
          } catch {
            // Ignore missing component.
          }
          const next = posix.dirname(cursor)
          if (next === cursor) break
          cursor = next
        }
        return false
      }
      const missingAncestors = new Set<string>()
      const pendingMasks: Array<{ src: string; dst: string; isDir: boolean; useTmpfs?: boolean }> = []
      const visitedLocal = new Set<string>()

      const scheduleLocalMask = (target: string, depth = 0): void => {
        if (depth > 8 || visitedLocal.has(target)) return
        visitedLocal.add(target)
        const realTarget = checkLocalFs ? resolvePathAllowMissingLeaf(target, 'linux') : target
        if (maskedDirs.some(dir => isPathWithinOrEqual(target, dir, 'linux') || isPathWithinOrEqual(realTarget, dir, 'linux'))) {
          return
        }
        if (checkLocalFs && realTarget !== target) {
          if (fullHostAccess) {
            scheduleLocalMask(realTarget, depth + 1)
            return
          }
          if (hasSymlinkBelowMountRoot(target)) {
            scheduleLocalMask(realTarget, depth + 1)
            return
          }
          const targetInMount = mountRoots.some(r => isPathWithinOrEqual(target, r, 'linux'))
          const realInMount = mountRoots.some(r => isPathWithinOrEqual(realTarget, r, 'linux'))
          if (!targetInMount && realInMount) {
            scheduleLocalMask(realTarget, depth + 1)
            return
          }
        }
        let info: ReturnType<typeof lstatSync> | undefined
        try {
          info = lstatSync(target)
        } catch {
          info = undefined
        }
        if (!info) {
          const enclosingWritable = checkLocalFs
            ? hostWritableRoots.find(w =>
                (realTarget !== w && isPathWithinOrEqual(realTarget, w, 'linux'))
                || (target !== w && isPathWithinOrEqual(target, w, 'linux')),
              )
            : undefined
          if (!checkLocalFs) {
            if (options.skipMissingHostDenyPaths || !denyInfo.explicitSet.has(target)) {
              return
            }
            const looksLikeFile = !looksLikeSubprocessProtectedDir(target) && (
              SQLITE_PATH_OR_SIDECAR_RE.test(target)
              || /\.[A-Za-z0-9]{1,8}$/u.test(posix.basename(target))
            )
            pendingMasks.push({
              src: looksLikeFile ? maskFile : maskDir,
              dst: target,
              isDir: !looksLikeFile,
              useTmpfs: !looksLikeFile && useTmpfsForDirMask,
            })
            if (!looksLikeFile) maskedDirs.push(target)
            return
          }
          if (!enclosingWritable) {
            // Missing paths outside all writableRoots are already read-only / unmounted in bwrap.
            return
          }
          if (options.skipMissingHostDenyPaths) {
            const anc = findReadOnlyFallbackAncestor(realTarget, hostWritableRoots, denyInfo.expanded, maskedDirs)
            if (anc) missingAncestors.add(anc)
            return
          }
          const placeholderTarget = realTarget
          const parentDir = posix.dirname(placeholderTarget)
          let parentIsDir = false
          try {
            parentIsDir = lstatSync(parentDir).isDirectory()
          } catch {
            parentIsDir = false
          }
          if (parentIsDir) {
            const looksLikeFile = !looksLikeSubprocessProtectedDir(placeholderTarget) && (
              SQLITE_PATH_OR_SIDECAR_RE.test(placeholderTarget)
              || /\.[A-Za-z0-9]{1,8}$/u.test(posix.basename(placeholderTarget))
            )
            if (looksLikeFile) {
              try {
                const fd = openSync(placeholderTarget, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o000)
                closeSync(fd)
                createdPlaceholders.push({ path: placeholderTarget, kind: 'file' })
              } catch {
                // Ignore EEXIST; still mask with maskFile.
              }
              pendingMasks.push({ src: maskFile, dst: placeholderTarget, isDir: false })
            } else {
              try {
                mkdirSync(placeholderTarget, { mode: 0o000 })
                createdPlaceholders.push({ path: placeholderTarget, kind: 'dir' })
              } catch {
                // Ignore EEXIST; still mask with maskDir/tmpfs.
              }
              pendingMasks.push({
                src: maskDir,
                dst: placeholderTarget,
                isDir: true,
                useTmpfs: useTmpfsForDirMask,
              })
              maskedDirs.push(placeholderTarget)
            }
            return
          }

          let cursor = parentDir
          let topMissing: string | undefined
          while (
            cursor
            && cursor !== '/'
            && cursor !== '.'
            && cursor !== enclosingWritable
            && isPathWithinOrEqual(cursor, enclosingWritable, 'linux')
          ) {
            if (!existsSync(cursor)) {
              topMissing = cursor
            } else {
              break
            }
            const nextParent = posix.dirname(cursor)
            if (nextParent === cursor) break
            cursor = nextParent
          }
          if (topMissing && existsSync(posix.dirname(topMissing))) {
            try {
              mkdirSync(topMissing, { mode: 0o000 })
              createdPlaceholders.push({ path: topMissing, kind: 'dir' })
            } catch {
              // Ignore EEXIST.
            }
            pendingMasks.push({
              src: maskDir,
              dst: topMissing,
              isDir: true,
              useTmpfs: useTmpfsForDirMask,
            })
            maskedDirs.push(topMissing)
            return
          }
          const anc = findReadOnlyFallbackAncestor(realTarget, hostWritableRoots, denyInfo.expanded, maskedDirs)
          if (anc) missingAncestors.add(anc)
          return
        }
        if (info.isSymbolicLink()) {
          if (realTarget !== target) {
            scheduleLocalMask(realTarget, depth + 1)
          }
          return
        }
        if (info.isDirectory()) {
          pendingMasks.push({ src: maskDir, dst: target, isDir: true, useTmpfs: useTmpfsForDirMask })
          maskedDirs.push(target)
        } else {
          pendingMasks.push({ src: maskFile, dst: target, isDir: false })
        }
      }

      for (const denied of denyInfo.expanded) {
        const realDenied = checkLocalFs ? resolvePathAllowMissingLeaf(denied, 'linux') : denied
        if (maskedDirs.some(dir => isPathWithinOrEqual(denied, dir, 'linux') || isPathWithinOrEqual(realDenied, dir, 'linux'))) {
          continue
        }
        if (checkLocalFs) {
          scheduleLocalMask(denied)
        } else {
          const looksLikeFile = !looksLikeSubprocessProtectedDir(denied) && (
            SQLITE_PATH_OR_SIDECAR_RE.test(denied)
            || /\.[A-Za-z0-9]{1,8}$/u.test(posix.basename(denied))
          )
          pendingMasks.push({
            src: looksLikeFile ? maskFile : maskDir,
            dst: denied,
            isDir: !looksLikeFile,
            useTmpfs: !looksLikeFile && useTmpfsForDirMask,
          })
          if (!looksLikeFile) maskedDirs.push(denied)
        }
      }

      const sortedAncestors = [...missingAncestors].sort((a, b) => a.length - b.length || a.localeCompare(b))
      const mountOps: Array<{ path: string; op: 'ro' | 'rw' }> = sortedAncestors.map(anc => ({ path: anc, op: 'ro' }))
      if (sortedAncestors.length > 0) {
        for (const w of hostWritableRoots) {
          if (sortedAncestors.some(anc => w !== anc && isPathWithinOrEqual(w, anc, 'linux'))) {
            mountOps.push({ path: w, op: 'rw' })
          }
        }
      }
      mountOps.sort((a, b) => a.path.length - b.path.length || a.path.localeCompare(b.path))
      for (const m of mountOps) {
        args.push(m.op === 'ro' ? '--ro-bind' : '--bind', m.path, m.path)
      }
      for (const m of pendingMasks) {
        if (m.useTmpfs) {
          args.push('--perms', '0000', '--tmpfs', m.dst)
        } else {
          args.push('--ro-bind', m.src, m.dst)
        }
      }
    }
    args.push('--chdir', chdirTarget)
    for (const [key, value] of Object.entries(env).sort(([a], [b]) => a.localeCompare(b))) {
      args.push('--setenv', key, value)
    }
    const usePrlimitCpu = request.limits?.cpus !== undefined && (!checkLocalFs || existsSync('/usr/bin/prlimit'))
    if (usePrlimitCpu) {
      const cpuLimitSeconds = Math.max(1, Math.ceil((request.timeoutMs / 1000) * Math.max(0.1, request.limits!.cpus!)))
      args.push('--', '/usr/bin/prlimit', `--cpu=${cpuLimitSeconds}`, '--', request.command, ...request.args)
    } else {
      args.push('--', request.command, ...request.args)
    }

    let cleaned = false
    const cleanup = (): void => {
      if (cleaned) return
      cleaned = true
      for (const placeholder of createdPlaceholders.reverse()) {
        try {
          if (placeholder.kind === 'file') unlinkSync(placeholder.path)
          else rmdirSync(placeholder.path)
        } catch {
          // Best-effort placeholder removal.
        }
      }
    }

    return {
      backend,
      platform: expectedPlatform,
      network,
      executable: bwrap,
      args,
      cwd: chdirTarget,
      env,
      readOnlyPaths: fullHostAccess ? [] : [...baseBinds, ...netBinds, ...extraRoBinds],
      writablePaths,
      ...(denyInfo.expanded.length > 0 ? { denyPaths: denyInfo.expanded } : {}),
      limitsEnforced: {
        memoryMiB: false,
        pidsLimit: false,
        cpus: usePrlimitCpu,
      },
      cleanup,
    }
  }

  if (backend === 'macos-seatbelt') {
    const sandboxExec = options.sandboxExecPath ?? DEFAULT_MACOS_SANDBOX_EXEC
    const filteredRo = readOnlyPaths.filter(entry =>
      entry !== '/' && entry !== '/Users' && entry !== '/private' && entry !== '/System' && entry !== '/usr'
      && !writablePaths.some(w => isPathWithinOrEqual(entry, w, 'darwin')))
    const env = sanitizeSubprocessEnv(request.env, request.cwd, network, expectedPlatform, filteredRo, fullHostAccess, request.extraAllowedEnvKeys)
    const seatbeltProfile = buildMacosSeatbeltCommandProfile({
      workspacePath: request.cwd,
      tmpPath: request.cwd,
      readOnlyRoots: filteredRo,
      writablePaths,
      executablePaths: [request.command],
      ...(denyInfo.expanded.length > 0 ? { denyPaths: denyInfo.expanded } : {}),
      workspaceWritable: true,
      allowNetwork: network === 'outbound-https',
      ...(fullHostAccess ? { allowDefaultHostAccess: true } : {}),
    })
    return {
      backend,
      platform: expectedPlatform,
      network,
      executable: sandboxExec,
      args: ['-p', seatbeltProfile, request.command, ...request.args],
      cwd: request.cwd,
      env,
      readOnlyPaths: filteredRo,
      writablePaths,
      ...(denyInfo.expanded.length > 0 ? { denyPaths: denyInfo.expanded } : {}),
      seatbeltProfile,
      limitsEnforced: {
        memoryMiB: false,
        pidsLimit: false,
        cpus: false,
      },
      cleanup: () => {},
    }
  }

  const env = sanitizeSubprocessEnv(request.env, request.cwd, network, expectedPlatform, undefined, false, request.extraAllowedEnvKeys)
  const powershellPath = options.powershellPath ?? DEFAULT_WINDOWS_POWERSHELL
  const spec = buildWindowsJobSpec({
    workspacePath: request.cwd,
    tmpPath: request.cwd,
    argv: [request.command, ...request.args],
    powershellPath,
    networkMode: network,
    ...(denyInfo.expanded.length > 0 ? { denyPaths: denyInfo.expanded } : {}),
    ...(request.requireDenyPaths ? { requireDenyPaths: true } : {}),
    readOnlyPaths,
    writablePaths,
    env,
    ...(request.stdin !== undefined ? { stdin: request.stdin } : {}),
    deadline: Date.now() + request.timeoutMs,
    timeoutMs: request.timeoutMs,
    maxOutputBytes: (request.maxStdoutBytes ?? DEFAULT_MAX_STDOUT_BYTES) + (request.maxStderrBytes ?? DEFAULT_MAX_STDERR_BYTES),
    ...(request.limits !== undefined ? { limits: request.limits } : {}),
  })
  const invocation = buildWindowsJobRunnerInvocation('<specPath>', powershellPath)
  return {
    backend,
    platform: expectedPlatform,
    network,
    executable: invocation.command,
    args: invocation.args,
    cwd: request.cwd,
    env: spec.env,
    readOnlyPaths,
    writablePaths,
    ...(spec.denyPaths.length > 0 ? { denyPaths: spec.denyPaths } : {}),
    isolationTokenMode: spec.isolationTokenMode,
    windowsJobLimits: spec.limits,
    limitsEnforced: {
      memoryMiB: spec.limits.memoryLimitBytes > 0,
      pidsLimit: spec.limits.activeProcessLimit > 0,
      cpus: true,
    },
    cleanup: () => {},
  }
}

export async function runIsolatedSubprocess(
  request: IsolatedSubprocessRequest,
  options: { backend?: IsolationBackendConfig; adapter?: IsolatedSubprocessAdapter } = {},
): Promise<IsolatedSubprocessResult> {
  const adapter = options.adapter
  const platform = adapter?.platform ?? process.platform
  const backend = resolveIsolationBackend(options.backend ?? 'auto', platform)
  const expectedPlatform: NodeJS.Platform = backend === 'linux-native' ? 'linux' : backend === 'macos-seatbelt' ? 'darwin' : 'win32'
  if (platform !== expectedPlatform) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: `platform-backend-mismatch:${platform}:${backend}`,
    }
  }

  const allowHostPaths = adapter !== undefined && process.platform !== expectedPlatform
  validateSubprocessRequest(request, expectedPlatform, allowHostPaths)

  const network: IsolatedSubprocessNetworkMode = request.network ?? 'none'
  const maxStdoutBytes = request.maxStdoutBytes ?? DEFAULT_MAX_STDOUT_BYTES
  const maxStderrBytes = request.maxStderrBytes ?? DEFAULT_MAX_STDERR_BYTES
  const killGraceMs = request.killGraceMs ?? DEFAULT_KILL_GRACE_MS
  const signal = request.signal ?? new AbortController().signal

  if (signal.aborted) {
    return {
      backend,
      sandboxed: false,
      status: 'cancelled',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: 'aborted-before-spawn',
    }
  }

  if (backend === 'macos-seatbelt') {
    const pathPlatform = allowHostPaths ? process.platform : 'darwin'
    const writablePaths = normalizeExtraPaths(
      request.writablePaths && request.writablePaths.length > 0 ? request.writablePaths : [request.cwd],
      pathPlatform,
      'writable',
    )
    const readOnlyRoots = normalizeExtraPaths(
      [dirname(request.command), ...(request.readOnlyPaths ?? [])],
      pathPlatform,
      'readOnly',
    ).filter(entry =>
      entry !== '/' && entry !== '/Users' && entry !== '/private' && entry !== '/System' && entry !== '/usr'
      && !writablePaths.some(w => isPathWithinOrEqual(entry, w, pathPlatform)))

    const macSandboxExecPath = adapter?.macos?.sandboxExecPath ?? adapter?.sandboxExecPath
    const macUid = adapter?.macos?.uid ?? adapter?.uid ?? process.getuid?.()
    const macSpawn = adapter?.macos?.spawn ?? adapter?.spawn
    const macKillGroup = adapter?.macos?.killProcessGroup ?? adapter?.killProcessGroup
    const macAdapter: MacosSeatbeltAdapter = {
      ...adapter?.macos,
      platform: adapter?.macos?.platform ?? platform,
      ...(macUid !== undefined ? { uid: macUid } : {}),
      ...(macSandboxExecPath !== undefined ? { sandboxExecPath: macSandboxExecPath } : {}),
      ...(macSpawn !== undefined ? { spawn: macSpawn } : {}),
      ...(macKillGroup !== undefined ? { killProcessGroup: macKillGroup } : {}),
    }
    const macResult = await runMacosSeatbeltCommand({
      workspacePath: request.cwd,
      tmpPath: request.cwd,
      argv: [request.command, ...request.args],
      readOnlyRoots,
      writablePaths,
      executablePaths: [request.command],
      ...(request.denyPaths !== undefined ? { denyPaths: request.denyPaths } : {}),
      ...(request.requireDenyPaths || request.fullHostAccess ? { requireDenyPaths: true } : {}),
      workspaceWritable: true,
      allowNetwork: network === 'outbound-https',
      ...(request.fullHostAccess ? { allowDefaultHostAccess: true } : {}),
      ...(request.allowOwnedSharedCwd || request.fullHostAccess ? { allowOwnedSharedCwd: true } : {}),
      env: request.env,
      ...(request.extraAllowedEnvKeys !== undefined ? { extraAllowedEnvKeys: request.extraAllowedEnvKeys } : {}),
      ...(request.stdin !== undefined ? { stdin: request.stdin } : {}),
      ...(request.maxStdinBytes !== undefined ? { maxStdinBytes: request.maxStdinBytes } : {}),
      deadline: Date.now() + request.timeoutMs,
      maxOutputBytes: maxStdoutBytes + maxStderrBytes,
      ...(macSandboxExecPath !== undefined ? { sandboxExecPath: macSandboxExecPath } : {}),
      signal,
    }, macAdapter)

    const macPreSpawnReasons = new Set([
      'non-root-macos-required',
      'invalid-input-or-signal',
      'invalid-command',
      'invalid-workspace-writable',
      'invalid-network-flag',
      'sandbox-exec-unavailable',
      'invalid-private-workspace',
      'invalid-private-tmp',
      'invalid-read-only-roots',
      'overbroad-read-only-root',
      'invalid-writable-paths',
      'overbroad-writable-path',
      'invalid-executable-paths',
      'invalid-deny-paths',
      'empty-deny-paths',
      'denied-path-conflict',
      'invalid-stdin',
      'invalid-deadline',
      'invalid-output-limit',
      'aborted-before-spawn',
      'deadline-expired-before-spawn',
      'sandbox-spawn-failed',
    ])
    const sandboxFailedBeforeSpawn = macResult.reason !== undefined && macPreSpawnReasons.has(macResult.reason)
    return {
      backend,
      sandboxed: !sandboxFailedBeforeSpawn,
      status: macResult.status === 'unknown' ? 'failed' : macResult.status,
      exitCode: macResult.exitCode ?? null,
      processSignal: null,
      stdout: macResult.stdout,
      stderr: macResult.stderr,
      ...(macResult.reason ? { reason: macResult.reason } : {}),
    }
  }

  if (backend === 'windows-job') {
    const winPowershellPath = adapter?.windows?.powershellPath ?? adapter?.powershellPath
    const winSpawn = adapter?.windows?.spawn ?? adapter?.spawn
    const pathPlatform = allowHostPaths ? process.platform : 'win32'
    const winWritablePaths = normalizeExtraPaths(
      request.writablePaths && request.writablePaths.length > 0 ? request.writablePaths : [request.cwd],
      pathPlatform,
      'writable',
    )
    const cmdDir = (pathPlatform === 'win32' ? win32 : posix).dirname(request.command)
    const winReadOnlyPaths = normalizeExtraPaths(
      [...(canonicalAbsolutePath(cmdDir, pathPlatform) ? [cmdDir] : []), ...(request.readOnlyPaths ?? [])],
      pathPlatform,
      'readOnly',
    )
    const winAdapter: WindowsJobAdapter = {
      ...adapter?.windows,
      platform: adapter?.windows?.platform ?? platform,
      ...(winPowershellPath !== undefined ? { powershellPath: winPowershellPath } : {}),
      ...(winSpawn !== undefined ? { spawn: winSpawn } : {}),
    }
    const winResult = await runWindowsJobProcess({
      workspacePath: request.cwd,
      tmpPath: request.cwd,
      argv: [request.command, ...request.args],
      ...(winPowershellPath !== undefined ? { powershellPath: winPowershellPath } : {}),
      networkMode: network,
      ...(request.denyPaths !== undefined ? { denyPaths: request.denyPaths } : {}),
      ...(request.requireDenyPaths || request.fullHostAccess ? { requireDenyPaths: true } : {}),
      readOnlyPaths: winReadOnlyPaths,
      writablePaths: winWritablePaths,
      ...(request.allowOwnedSharedCwd || request.fullHostAccess ? { allowOwnedSharedCwd: true } : {}),
      env: request.env,
      ...(request.extraAllowedEnvKeys !== undefined ? { extraAllowedEnvKeys: request.extraAllowedEnvKeys } : {}),
      ...(request.stdin !== undefined ? { stdin: request.stdin } : {}),
      ...(request.maxStdinBytes !== undefined ? { maxStdinBytes: request.maxStdinBytes } : {}),
      deadline: Date.now() + request.timeoutMs,
      maxOutputBytes: maxStdoutBytes + maxStderrBytes,
      ...(request.limits !== undefined ? { limits: request.limits } : {}),
      signal,
    }, winAdapter)

    const winPreSpawnReasons = new Set([
      'windows-required',
      'invalid-input-or-signal',
      'invalid-command',
      'invalid-private-workspace',
      'invalid-private-tmp',
      'invalid-deny-paths',
      'empty-deny-paths',
      'denied-path-conflict',
      'invalid-stdin',
      'invalid-deadline',
      'invalid-output-limit',
      'aborted-before-spawn',
      'deadline-expired-before-spawn',
      'windows-job-runner-unavailable',
      'windows-job-spawn-failed',
      'appcontainer-failed',
      'deny-path-acl-failed',
    ])
    const sandboxFailedBeforeSpawn = winResult.reason !== undefined && winPreSpawnReasons.has(winResult.reason)
    return {
      backend,
      sandboxed: !sandboxFailedBeforeSpawn,
      status: winResult.status === 'unknown' ? 'failed' : winResult.status,
      exitCode: winResult.exitCode ?? null,
      processSignal: null,
      stdout: winResult.stdout,
      stderr: winResult.stderr,
      ...(winResult.reason ? { reason: winResult.reason } : {}),
    }
  }

  // linux-native via bubblewrap (no pre-built LinuxRuntime tarball or SQLite ledger required)
  const bwrap = adapter?.bwrapPath ?? DEFAULT_BWRAP_PATH
  const verifyExec = adapter?.verifyExecutable ?? (p => defaultVerifyExecutable(p, 'linux'))
  if (!canonicalAbsolutePath(bwrap, 'linux') || !verifyExec(bwrap)) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: 'sandbox-unavailable:bwrap',
    }
  }
  if (!adapter?.spawn && process.platform === 'linux') {
    const usernsProbe = adapter?.probeUserns?.(bwrap) ?? probeLinuxBwrapUsernsSync(bwrap)
    if (!usernsProbe.available) {
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: `userns-unavailable:${usernsProbe.reason ?? 'failed'}`,
      }
    }
  } else if (adapter?.probeUserns) {
    const usernsProbe = adapter.probeUserns(bwrap)
    if (!usernsProbe.available) {
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: `userns-unavailable:${usernsProbe.reason ?? 'failed'}`,
      }
    }
  }

  const linuxUid = adapter?.uid ?? process.getuid?.()
  const allowSharedCwd = request.allowOwnedSharedCwd === true || request.fullHostAccess === true
  const cwdOk = allowSharedCwd
    ? await linuxOwnedSharedDirOk(request.cwd, linuxUid, request.fullHostAccess === true)
    : await linuxPrivateDirOk(request.cwd, linuxUid) && await safeWorkspaceTree(request.cwd)
  if (!cwdOk) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: 'invalid-private-workspace',
    }
  }

  const denyCheck = expandSubprocessDenyPaths(request.denyPaths, 'linux', true)
  if ((request.requireDenyPaths || request.fullHostAccess) && denyCheck.expanded.length === 0) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: 'empty-deny-paths',
    }
  }
  const linuxWritables = normalizeExtraPaths(
    request.writablePaths && request.writablePaths.length > 0 ? request.writablePaths : [request.cwd],
    'linux',
    'writable',
  )
  if (hasDenyPathConflict(request.cwd, request.command, linuxWritables, request.fullHostAccess === true, denyCheck.expanded, 'linux', true)) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: 'denied-path-conflict',
    }
  }

  let maskRoot: string | undefined
  let maskDirPath: string | undefined
  let maskFilePath: string | undefined
  const createdPlaceholders: Array<{ path: string; kind: 'file' | 'dir' }> = []
  if (denyCheck.expanded.length > 0) {
    maskRoot = mkdtempSync(join(tmpdir(), 'ray-iso-mask-'))
    chmodSync(maskRoot, 0o700)
    maskDirPath = join(maskRoot, 'd')
    maskFilePath = join(maskRoot, 'f')
    mkdirSync(maskDirPath, { mode: 0o555 })
    chmodSync(maskDirPath, 0o555)
    writeFileSync(maskFilePath, '', { mode: 0o000 })
    chmodSync(maskFilePath, 0o000)

    if (!adapter?.spawn && process.platform === 'linux') {
      const resolvedWritables = linuxWritables.map(w => resolvePathAllowMissingLeaf(w, 'linux'))
      const allWritableRoots = [...new Set([...linuxWritables, ...resolvedWritables])]
      const placeholderDirs: string[] = []
      for (const denied of denyCheck.expanded) {
        const target = resolvePathAllowMissingLeaf(denied, 'linux')
        if (placeholderDirs.some(dir => isPathWithinOrEqual(target, dir, 'linux'))) {
          continue
        }
        let targetExists = existsSync(target)
        if (!targetExists) {
          try {
            lstatSync(target)
            targetExists = true
          } catch {
            targetExists = false
          }
        }
        if (targetExists) continue
        const enclosingWritable = allWritableRoots.find(w =>
          target !== w && isPathWithinOrEqual(target, w, 'linux'),
        )
        if (!enclosingWritable) continue
        const parent = posix.dirname(target)
        let parentIsDir = false
        try {
          parentIsDir = lstatSync(parent).isDirectory()
        } catch {
          parentIsDir = false
        }
        if (parentIsDir) {
          const isFileLeaf = !looksLikeSubprocessProtectedDir(target) && (
            SQLITE_PATH_OR_SIDECAR_RE.test(target)
            || /\.[A-Za-z0-9]{1,8}$/u.test(posix.basename(target))
          )
          if (isFileLeaf) {
            try {
              const fd = openSync(target, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o000)
              closeSync(fd)
              createdPlaceholders.push({ path: target, kind: 'file' })
            } catch {
              // Ignore concurrent creation.
            }
          } else {
            try {
              mkdirSync(target, { mode: 0o000 })
              createdPlaceholders.push({ path: target, kind: 'dir' })
            } catch {
              // Ignore concurrent creation.
            }
            placeholderDirs.push(target)
          }
          continue
        }

        // Intermediate parent directories don't exist inside enclosingWritable:
        // create top-most missing directory placeholder strictly inside enclosingWritable.
        let cursor = parent
        let topMissing: string | undefined
        while (cursor && cursor !== '/' && cursor !== '.' && cursor !== enclosingWritable && isPathWithinOrEqual(cursor, enclosingWritable, 'linux')) {
          if (!existsSync(cursor)) {
            topMissing = cursor
          } else {
            break
          }
          const nextParent = posix.dirname(cursor)
          if (nextParent === cursor) break
          cursor = nextParent
        }
        if (topMissing && existsSync(posix.dirname(topMissing))) {
          try {
            mkdirSync(topMissing, { mode: 0o000 })
            createdPlaceholders.push({ path: topMissing, kind: 'dir' })
          } catch {
            // Ignore concurrent creation.
          }
          placeholderDirs.push(topMissing)
        }
      }
    }
  }
  let planCleanup: (() => void) | undefined
  const cleanupMask = (): void => {
    try {
      planCleanup?.()
    } catch {
      // Best-effort plan placeholder removal.
    }
    for (const placeholder of createdPlaceholders.reverse()) {
      try {
        if (placeholder.kind === 'file') unlinkSync(placeholder.path)
        else rmdirSync(placeholder.path)
      } catch {
        // Ignore cleanup errors on temp placeholder.
      }
    }
    if (!maskRoot) return
    try {
      rmSync(maskRoot, { recursive: true, force: true })
    } catch {
      // Ignore cleanup errors on temp mask root.
    }
    maskRoot = undefined
  }

  const plan = buildIsolatedSubprocessPlan(request, {
    backend: 'linux-native',
    platform: 'linux',
    bwrapPath: bwrap,
    ...(maskDirPath !== undefined ? { maskDirPath } : {}),
    ...(maskFilePath !== undefined ? { maskFilePath } : {}),
    skipMissingHostDenyPaths: adapter?.spawn === undefined && process.platform === 'linux',
  })
  planCleanup = plan.cleanup
  const spawnImpl = adapter?.spawn ?? spawn
  const killGroup = adapter?.killProcessGroup ?? ((pid: number, sig: NodeJS.Signals) => {
    try { process.kill(-pid, sig) } catch { try { process.kill(pid, sig) } catch {} }
  })

  return await new Promise<IsolatedSubprocessResult>(resolveResult => {
    let stdout = Buffer.alloc(0)
    let stderr = Buffer.alloc(0)
    let stopStatus: IsolatedSubprocessResult['status'] | undefined
    let stopReason: string | undefined
    let settled = false
    let graceTimer: NodeJS.Timeout | undefined

    let child: ReturnType<typeof spawn>
    try {
      child = spawnImpl(plan.executable, [...plan.args], {
        cwd: plan.cwd,
        env: plan.env,
        stdio: ['pipe', 'pipe', 'pipe'],
        detached: true,
        windowsHide: true,
      })
    } catch (error) {
      cleanupMask()
      resolveResult({
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: `sandbox-spawn-failed:${error instanceof Error ? error.message : 'unknown'}`,
      })
      return
    }

    const settle = (result: IsolatedSubprocessResult): void => {
      if (settled) return
      settled = true
      clearTimeout(deadlineTimer)
      if (graceTimer) clearTimeout(graceTimer)
      signal.removeEventListener('abort', onAbort)
      cleanupMask()
      resolveResult(result)
    }

    const stop = (status: IsolatedSubprocessResult['status'], reason: string): void => {
      if (stopStatus || settled) return
      stopStatus = status
      stopReason = reason
      if (child.pid !== undefined) killGroup(child.pid, 'SIGTERM')
      else child.kill('SIGTERM')
      graceTimer = setTimeout(() => {
        if (child.pid !== undefined) killGroup(child.pid, 'SIGKILL')
        else child.kill('SIGKILL')
      }, killGraceMs)
    }

    const deadlineTimer = setTimeout(() => stop('timed-out', 'timeout'), request.timeoutMs)
    const onAbort = (): void => stop('cancelled', 'aborted')
    signal.addEventListener('abort', onAbort, { once: true })
    if (signal.aborted) onAbort()

    child.stdout?.on('data', (chunk: Buffer) => {
      const remaining = Math.max(0, maxStdoutBytes - stdout.length)
      stdout = Buffer.concat([stdout, chunk.subarray(0, remaining)])
      if (chunk.length > remaining) stop('output-limit', 'stdout-limit')
    })

    child.stderr?.on('data', (chunk: Buffer) => {
      const remaining = Math.max(0, maxStderrBytes - stderr.length)
      stderr = Buffer.concat([stderr, chunk.subarray(0, remaining)])
      if (chunk.length > remaining) stop('output-limit', 'stderr-limit')
    })

    child.on('error', error => {
      settle({
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: decodeUtf8Strict(stdout) ?? '',
        stderr: decodeUtf8Strict(stderr) ?? '',
        reason: `sandbox-error:${error.message}`,
      })
    })

    child.on('close', (code, procSignal) => {
      const outText = decodeUtf8Strict(stdout)
      const errText = decodeUtf8Strict(stderr)
      const invalidUtf8 = outText === undefined || errText === undefined
      const status: IsolatedSubprocessResult['status'] = stopStatus
        ?? (invalidUtf8 || code !== 0 ? 'failed' : 'succeeded')
      settle({
        backend,
        sandboxed: true,
        status,
        exitCode: code,
        processSignal: procSignal,
        stdout: outText ?? '',
        stderr: errText ?? '',
        ...(stopReason ? { reason: stopReason } : invalidUtf8 ? { reason: 'invalid-utf8-output' } : {}),
      })
    })

    child.stdin?.on('error', () => {})
    child.stdin?.end(request.stdin ?? '')
  })
}

function linuxPrivateDirOkSync(path: string, uid: number | undefined): boolean {
  if (!canonicalAbsolutePath(path, 'linux')) return false
  try {
    if (realpathSync(path) !== path) return false
    const info = lstatSync(path)
    return isPrivateDirectoryStats(info, 'linux', uid, 0o700)
  } catch {
    return false
  }
}

function linuxOwnedSharedDirOkSync(path: string, uid: number | undefined, allowAnyOwner: boolean): boolean {
  if (!canonicalAbsolutePath(path, 'linux')) return false
  try {
    const resolved = realpathSync(path)
    const info = lstatSync(resolved)
    if (!info.isDirectory() || info.isSymbolicLink()) return false
    return allowAnyOwner || matchesOwnerUid(info.uid, 'linux', uid)
  } catch {
    return false
  }
}

export function runIsolatedSubprocessSync(
  request: IsolatedSubprocessRequest,
  options: { backend?: IsolationBackendConfig; adapter?: Pick<IsolatedSubprocessAdapter, 'platform' | 'uid' | 'bwrapPath' | 'sandboxExecPath' | 'powershellPath' | 'verifyExecutable' | 'probeUserns' | 'spawnSync'> } = {},
): IsolatedSubprocessResult {
  const adapter = options.adapter
  const platform = adapter?.platform ?? process.platform
  const backend = resolveIsolationBackend(options.backend ?? 'auto', platform)
  const expectedPlatform: NodeJS.Platform = backend === 'linux-native' ? 'linux' : backend === 'macos-seatbelt' ? 'darwin' : 'win32'
  if (platform !== expectedPlatform) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: `platform-backend-mismatch:${platform}:${backend}`,
    }
  }

  validateSubprocessRequest(request, expectedPlatform, false)
  if (request.signal?.aborted) {
    return {
      backend,
      sandboxed: false,
      status: 'cancelled',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: 'aborted-before-spawn',
    }
  }

  const maxStdoutBytes = request.maxStdoutBytes ?? DEFAULT_MAX_STDOUT_BYTES
  const maxStderrBytes = request.maxStderrBytes ?? DEFAULT_MAX_STDERR_BYTES
  const verifyExec = adapter?.verifyExecutable ?? (p => defaultVerifyExecutable(p, expectedPlatform))
  const syncSpawn = adapter?.spawnSync ?? spawnSync

  if (backend === 'linux-native') {
    const bwrap = adapter?.bwrapPath ?? DEFAULT_BWRAP_PATH
    if (!canonicalAbsolutePath(bwrap, 'linux') || !verifyExec(bwrap)) {
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: 'sandbox-unavailable:bwrap',
      }
    }
    if (process.platform === 'linux' || adapter?.probeUserns) {
      const usernsProbe = adapter?.probeUserns?.(bwrap) ?? probeLinuxBwrapUsernsSync(bwrap)
      if (!usernsProbe.available) {
        return {
          backend,
          sandboxed: false,
          status: 'failed',
          exitCode: null,
          processSignal: null,
          stdout: '',
          stderr: '',
          reason: `userns-unavailable:${usernsProbe.reason ?? 'failed'}`,
        }
      }
    }
    const linuxUid = adapter?.uid ?? process.getuid?.()
    const allowSharedCwd = request.allowOwnedSharedCwd === true || request.fullHostAccess === true
    const cwdOk = allowSharedCwd
      ? linuxOwnedSharedDirOkSync(request.cwd, linuxUid, request.fullHostAccess === true)
      : linuxPrivateDirOkSync(request.cwd, linuxUid) && safeWorkspaceTreeSync(request.cwd)
    if (!cwdOk) {
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: 'invalid-private-workspace',
      }
    }
    const denyCheck = expandSubprocessDenyPaths(request.denyPaths, 'linux', true)
    if ((request.requireDenyPaths || request.fullHostAccess) && denyCheck.expanded.length === 0) {
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: 'empty-deny-paths',
      }
    }
    const linuxWritables = normalizeExtraPaths(
      request.writablePaths && request.writablePaths.length > 0 ? request.writablePaths : [request.cwd],
      'linux',
      'writable',
    )
    if (hasDenyPathConflict(request.cwd, request.command, linuxWritables, request.fullHostAccess === true, denyCheck.expanded, 'linux', true)) {
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: 'denied-path-conflict',
      }
    }

    let maskRoot: string | undefined
    let maskDirPath: string | undefined
    let maskFilePath: string | undefined
    const createdPlaceholders: Array<{ path: string; kind: 'file' | 'dir' }> = []
    if (denyCheck.expanded.length > 0) {
      maskRoot = mkdtempSync(join(tmpdir(), 'ray-iso-mask-'))
      chmodSync(maskRoot, 0o700)
      maskDirPath = join(maskRoot, 'd')
      maskFilePath = join(maskRoot, 'f')
      mkdirSync(maskDirPath, { mode: 0o555 })
      chmodSync(maskDirPath, 0o555)
      writeFileSync(maskFilePath, '', { mode: 0o000 })
      chmodSync(maskFilePath, 0o000)

      if (process.platform === 'linux') {
        const resolvedWritables = linuxWritables.map(w => resolvePathAllowMissingLeaf(w, 'linux'))
        const allWritableRoots = [...new Set([...linuxWritables, ...resolvedWritables])]
        const placeholderDirs: string[] = []
        for (const denied of denyCheck.expanded) {
          const target = resolvePathAllowMissingLeaf(denied, 'linux')
          if (placeholderDirs.some(dir => isPathWithinOrEqual(target, dir, 'linux'))) continue
          if (existsSync(target)) continue
          const enclosingWritable = allWritableRoots.find(w => target !== w && isPathWithinOrEqual(target, w, 'linux'))
          if (!enclosingWritable) continue
          const parent = posix.dirname(target)
          let parentIsDir = false
          try { parentIsDir = lstatSync(parent).isDirectory() } catch { parentIsDir = false }
          if (parentIsDir) {
            const isFileLeaf = !looksLikeSubprocessProtectedDir(target) && (
              SQLITE_PATH_OR_SIDECAR_RE.test(target)
              || /\.[A-Za-z0-9]{1,8}$/u.test(posix.basename(target))
            )
            if (isFileLeaf) {
              try {
                const fd = openSync(target, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o000)
                closeSync(fd)
                createdPlaceholders.push({ path: target, kind: 'file' })
              } catch { /* ignore */ }
            } else {
              try {
                mkdirSync(target, { mode: 0o000 })
                createdPlaceholders.push({ path: target, kind: 'dir' })
              } catch { /* ignore */ }
              placeholderDirs.push(target)
            }
            continue
          }
          let cursor = parent
          let topMissing: string | undefined
          while (cursor && cursor !== '/' && cursor !== '.' && cursor !== enclosingWritable && isPathWithinOrEqual(cursor, enclosingWritable, 'linux')) {
            if (!existsSync(cursor)) topMissing = cursor
            else break
            const nextParent = posix.dirname(cursor)
            if (nextParent === cursor) break
            cursor = nextParent
          }
          if (topMissing && existsSync(posix.dirname(topMissing))) {
            try {
              mkdirSync(topMissing, { mode: 0o000 })
              createdPlaceholders.push({ path: topMissing, kind: 'dir' })
            } catch { /* ignore */ }
            placeholderDirs.push(topMissing)
          }
        }
      }
    }

    let plan: IsolatedSubprocessPlan | undefined
    try {
      plan = buildIsolatedSubprocessPlan(request, {
        backend: 'linux-native',
        platform: 'linux',
        bwrapPath: bwrap,
        ...(maskDirPath !== undefined ? { maskDirPath } : {}),
        ...(maskFilePath !== undefined ? { maskFilePath } : {}),
        skipMissingHostDenyPaths: process.platform === 'linux',
      })
      const run = syncSpawn(plan.executable, [...plan.args], {
        cwd: plan.cwd,
        env: plan.env,
        ...(request.stdin !== undefined ? { input: request.stdin } : {}),
        stdio: ['pipe', 'pipe', 'pipe'],
        timeout: request.timeoutMs,
        maxBuffer: Math.max(maxStdoutBytes, maxStderrBytes) * 2,
        windowsHide: true,
      })
      const stdoutBuf = Buffer.isBuffer(run.stdout) ? run.stdout : Buffer.from(run.stdout ?? '', 'utf8')
      const stderrBuf = Buffer.isBuffer(run.stderr) ? run.stderr : Buffer.from(run.stderr ?? '', 'utf8')
      if (run.error) {
        const errCode = (run.error as NodeJS.ErrnoException).code
        if (errCode === 'ETIMEDOUT') {
          return {
            backend,
            sandboxed: true,
            status: 'timed-out',
            exitCode: run.status,
            processSignal: run.signal,
            stdout: decodeUtf8Strict(stdoutBuf.subarray(0, maxStdoutBytes)) ?? '',
            stderr: decodeUtf8Strict(stderrBuf.subarray(0, maxStderrBytes)) ?? '',
            reason: 'timeout',
          }
        }
        if (errCode === 'ENOBUFS') {
          return {
            backend,
            sandboxed: true,
            status: 'output-limit',
            exitCode: run.status,
            processSignal: run.signal,
            stdout: decodeUtf8Strict(stdoutBuf.subarray(0, maxStdoutBytes)) ?? '',
            stderr: decodeUtf8Strict(stderrBuf.subarray(0, maxStderrBytes)) ?? '',
            reason: 'output-limit',
          }
        }
        return {
          backend,
          sandboxed: false,
          status: 'failed',
          exitCode: run.status,
          processSignal: run.signal,
          stdout: '',
          stderr: '',
          reason: `sandbox-spawn-failed:${run.error.message}`,
        }
      }
      if (stdoutBuf.length > maxStdoutBytes || stderrBuf.length > maxStderrBytes) {
        return {
          backend,
          sandboxed: true,
          status: 'output-limit',
          exitCode: run.status,
          processSignal: run.signal,
          stdout: decodeUtf8Strict(stdoutBuf.subarray(0, maxStdoutBytes)) ?? '',
          stderr: decodeUtf8Strict(stderrBuf.subarray(0, maxStderrBytes)) ?? '',
          reason: stdoutBuf.length > maxStdoutBytes ? 'stdout-limit' : 'stderr-limit',
        }
      }
      const outText = decodeUtf8Strict(stdoutBuf)
      const errText = decodeUtf8Strict(stderrBuf)
      const invalidUtf8 = outText === undefined || errText === undefined
      return {
        backend,
        sandboxed: true,
        status: invalidUtf8 || run.status !== 0 ? 'failed' : 'succeeded',
        exitCode: run.status,
        processSignal: run.signal,
        stdout: outText ?? '',
        stderr: errText ?? '',
        ...(invalidUtf8 ? { reason: 'invalid-utf8-output' } : {}),
      }
    } finally {
      try { plan?.cleanup?.() } catch {}
      for (const placeholder of createdPlaceholders.reverse()) {
        try {
          if (placeholder.kind === 'file') unlinkSync(placeholder.path)
          else rmdirSync(placeholder.path)
        } catch {}
      }
      if (maskRoot) {
        try { rmSync(maskRoot, { recursive: true, force: true }) } catch {}
      }
    }
  }

  let plan: IsolatedSubprocessPlan
  try {
    plan = buildIsolatedSubprocessPlan(request, {
      backend,
      platform: expectedPlatform,
      ...(adapter?.sandboxExecPath !== undefined ? { sandboxExecPath: adapter.sandboxExecPath } : {}),
      ...(adapter?.powershellPath !== undefined ? { powershellPath: adapter.powershellPath } : {}),
    })
  } catch (error) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: error instanceof Error ? error.message : 'sandbox-plan-failed',
    }
  }
  if (backend === 'macos-seatbelt') {
    const uid = adapter?.uid ?? process.getuid?.()
    if (typeof uid !== 'number' || uid <= 0 || !verifyExec(plan.executable)) {
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: null,
        processSignal: null,
        stdout: '',
        stderr: '',
        reason: typeof uid !== 'number' || uid <= 0 ? 'non-root-macos-required' : 'sandbox-exec-unavailable',
      }
    }
    try {
      const run = syncSpawn(plan.executable, [...plan.args], {
        cwd: plan.cwd,
        env: plan.env,
        ...(request.stdin !== undefined ? { input: request.stdin } : {}),
        stdio: ['pipe', 'pipe', 'pipe'],
        timeout: request.timeoutMs,
        maxBuffer: Math.max(maxStdoutBytes, maxStderrBytes) * 2,
        windowsHide: true,
      })
      const stdoutBuf = Buffer.isBuffer(run.stdout) ? run.stdout : Buffer.from(run.stdout ?? '', 'utf8')
      const stderrBuf = Buffer.isBuffer(run.stderr) ? run.stderr : Buffer.from(run.stderr ?? '', 'utf8')
      if (run.error) {
        const errCode = (run.error as NodeJS.ErrnoException).code
        return {
          backend,
          sandboxed: errCode === 'ETIMEDOUT' || errCode === 'ENOBUFS',
          status: errCode === 'ETIMEDOUT' ? 'timed-out' : errCode === 'ENOBUFS' ? 'output-limit' : 'failed',
          exitCode: run.status,
          processSignal: run.signal,
          stdout: decodeUtf8Strict(stdoutBuf.subarray(0, maxStdoutBytes)) ?? '',
          stderr: decodeUtf8Strict(stderrBuf.subarray(0, maxStderrBytes)) ?? '',
          reason: errCode === 'ETIMEDOUT' ? 'timeout' : errCode === 'ENOBUFS' ? 'output-limit' : `sandbox-spawn-failed:${run.error.message}`,
        }
      }
      const outText = decodeUtf8Strict(stdoutBuf)
      const errText = decodeUtf8Strict(stderrBuf)
      const invalidUtf8 = outText === undefined || errText === undefined
      return {
        backend,
        sandboxed: true,
        status: invalidUtf8 || run.status !== 0 ? 'failed' : 'succeeded',
        exitCode: run.status,
        processSignal: run.signal,
        stdout: outText ?? '',
        stderr: errText ?? '',
        ...(invalidUtf8 ? { reason: 'invalid-utf8-output' } : {}),
      }
    } finally {
      try { plan.cleanup?.() } catch {}
    }
  }

  // windows-job synchronous execution
  const powershellPath = adapter?.powershellPath ?? DEFAULT_WINDOWS_POWERSHELL
  if (!canonicalAbsolutePath(powershellPath, 'win32') || !verifyExec(powershellPath)) {
    return {
      backend,
      sandboxed: false,
      status: 'failed',
      exitCode: null,
      processSignal: null,
      stdout: '',
      stderr: '',
      reason: 'windows-job-runner-unavailable',
    }
  }
  const specDir = mkdtempSync(join(tmpdir(), 'dsh-winjob-sync-'))
  try {
    try { chmodSync(specDir, 0o700) } catch {}
    const specPath = join(specDir, 'spec.json')
    const network: IsolatedSubprocessNetworkMode = request.network ?? 'none'
    const spec = buildWindowsJobSpec({
      workspacePath: request.cwd,
      tmpPath: request.cwd,
      argv: [request.command, ...request.args],
      powershellPath,
      networkMode: network,
      ...(plan.denyPaths !== undefined ? { denyPaths: plan.denyPaths } : {}),
      ...(request.requireDenyPaths || request.fullHostAccess ? { requireDenyPaths: true } : {}),
      readOnlyPaths: plan.readOnlyPaths,
      writablePaths: plan.writablePaths,
      env: request.env,
      ...(request.extraAllowedEnvKeys !== undefined ? { extraAllowedEnvKeys: request.extraAllowedEnvKeys } : {}),
      ...(request.stdin !== undefined ? { stdin: request.stdin } : {}),
      deadline: Date.now() + request.timeoutMs,
      timeoutMs: request.timeoutMs,
      maxOutputBytes: maxStdoutBytes + maxStderrBytes,
      ...(request.limits !== undefined ? { limits: request.limits } : {}),
    })
    writeFileSync(specPath, JSON.stringify({ ...spec, controlOnStdin: false }), { encoding: 'utf8', mode: 0o600 })
    const invocation = buildWindowsJobRunnerInvocation(specPath, powershellPath)
    const run = syncSpawn(invocation.command, [...invocation.args, '-Passthrough'], {
      cwd: request.cwd,
      env: buildWindowsHostRunnerEnv(spec.env, specDir),
      stdio: ['pipe', 'pipe', 'pipe'],
      timeout: request.timeoutMs,
      maxBuffer: Math.max(maxStdoutBytes, maxStderrBytes) * 2,
      windowsHide: true,
    })
    const stdoutBuf = Buffer.isBuffer(run.stdout) ? run.stdout : Buffer.from(run.stdout ?? '', 'utf8')
    const stderrBuf = Buffer.isBuffer(run.stderr) ? run.stderr : Buffer.from(run.stderr ?? '', 'utf8')
    if (run.error) {
      const errCode = (run.error as NodeJS.ErrnoException).code
      if (errCode === 'ETIMEDOUT') {
        return {
          backend,
          sandboxed: true,
          status: 'timed-out',
          exitCode: run.status,
          processSignal: run.signal,
          stdout: decodeUtf8Strict(stdoutBuf.subarray(0, maxStdoutBytes)) ?? '',
          stderr: decodeUtf8Strict(stderrBuf.subarray(0, maxStderrBytes)) ?? '',
          reason: 'timeout',
        }
      }
      if (errCode === 'ENOBUFS') {
        return {
          backend,
          sandboxed: true,
          status: 'output-limit',
          exitCode: run.status,
          processSignal: run.signal,
          stdout: decodeUtf8Strict(stdoutBuf.subarray(0, maxStdoutBytes)) ?? '',
          stderr: decodeUtf8Strict(stderrBuf.subarray(0, maxStderrBytes)) ?? '',
          reason: 'output-limit',
        }
      }
      return {
        backend,
        sandboxed: false,
        status: 'failed',
        exitCode: run.status,
        processSignal: run.signal,
        stdout: '',
        stderr: '',
        reason: `sandbox-spawn-failed:${run.error.message}`,
      }
    }
    if (stdoutBuf.length > maxStdoutBytes || stderrBuf.length > maxStderrBytes) {
      return {
        backend,
        sandboxed: true,
        status: 'output-limit',
        exitCode: run.status,
        processSignal: run.signal,
        stdout: decodeUtf8Strict(stdoutBuf.subarray(0, maxStdoutBytes)) ?? '',
        stderr: decodeUtf8Strict(stderrBuf.subarray(0, maxStderrBytes)) ?? '',
        reason: stdoutBuf.length > maxStdoutBytes ? 'stdout-limit' : 'stderr-limit',
      }
    }
    const outText = decodeUtf8Strict(stdoutBuf)
    const errText = decodeUtf8Strict(stderrBuf)
    const invalidUtf8 = outText === undefined || errText === undefined
    return {
      backend,
      sandboxed: true,
      status: invalidUtf8 || run.status !== 0 ? 'failed' : 'succeeded',
      exitCode: run.status,
      processSignal: run.signal,
      stdout: outText ?? '',
      stderr: errText ?? '',
      ...(invalidUtf8 ? { reason: 'invalid-utf8-output' } : {}),
    }
  } finally {
    try { plan.cleanup?.() } catch {}
    try { rmSync(specDir, { recursive: true, force: true }) } catch {}
  }
}

export function createIsolatedSubprocessRunner(
  defaults: { backend?: IsolationBackendConfig; adapter?: IsolatedSubprocessAdapter } = {},
): { run(request: IsolatedSubprocessRequest): Promise<IsolatedSubprocessResult> } {
  return {
    run: (request: IsolatedSubprocessRequest) => runIsolatedSubprocess(request, defaults),
  }
}
