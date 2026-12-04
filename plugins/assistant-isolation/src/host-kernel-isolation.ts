import {
  filterKernelExtraWritableRoots,
  getRayWritableSubtrees,
  isOverbroadIsolationWritableRoot,
  type ResolvedHostWritableScope,
  type TurnIsolationScope,
} from '@dsh-ray/assistant-growth-contract'
import type { Context } from '@deepseek-ai/cordis'
import {
  accessSync,
  chmodSync,
  closeSync,
  constants,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  realpathSync,
  rmSync,
  rmdirSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { join, posix, win32 } from 'node:path'
import {
  resolveDshHomeDir,
  resolvePathAllowMissingLeaf,
  resolvePathAllowMissingLeafStrict,
  resolveUnifiedDenyPaths,
} from './deny-paths.js'
import {
  buildSandboxEnvAllowlist,
  ensureSandboxCacheDirs,
  resolveSandboxCacheDirs,
  type SandboxCacheDirs,
} from './env-allowlist.js'
import { canonicalAbsolutePath, isPathWithinOrEqual } from './fs-ownership.js'
import { buildMacosSeatbeltCommandProfile, DEFAULT_MACOS_SANDBOX_EXEC } from './macos-command.js'
import { resolveIsolationBackend, type IsolationBackendConfig } from './platform.js'
import { probeLinuxBwrapUsernsSync, type LinuxBwrapUsernsProbeResult } from './probe.js'
import { DEFAULT_BWRAP_PATH } from './subprocess.js'
import {
  buildWindowsJobRunnerInvocation,
  buildWindowsJobSpec,
  DEFAULT_WINDOWS_POWERSHELL,
  WINDOWS_JOB_RUNNER_SCRIPT,
} from './windows-job.js'

export type RayHomeResolver = () => string | undefined

export interface HostKernelIsolationOptions {
  readonly backend?: IsolationBackendConfig
  readonly platform?: NodeJS.Platform
  readonly bwrapPath?: string
  readonly sandboxExecPath?: string
  readonly powershellPath?: string
  readonly verifyExecutable?: (path: string) => boolean
  readonly probeUserns?: (bwrapPath: string) => LinuxBwrapUsernsProbeResult
  readonly extraDenyPaths?: readonly string[]
  readonly extraWritableRoots?: readonly string[]
  readonly rayHome?: string
  readonly dshHome?: string
  readonly homeDir?: string
}

interface SubprocessSpawnSpecLike {
  argv: readonly string[]
  cwd: string
  env?: NodeJS.ProcessEnv | undefined
  stdio: unknown
  graceMs: number
  signal?: AbortSignal | undefined
}

interface SubprocessHandleLike {
  done: Promise<unknown>
}

interface SubprocessTerminalSpecLike {
  argv: readonly string[]
  cwd: string
  env?: NodeJS.ProcessEnv | undefined
}

interface SubprocessRuntimeLike {
  spawn(spec: SubprocessSpawnSpecLike): SubprocessHandleLike
  spawnTerminal(spec: SubprocessTerminalSpecLike): Promise<SubprocessHandleLike>
}

interface ShellExecSpecLike {
  command: string
  workdir: string
}

interface ShellExecutorLike {
  execute(spec: ShellExecSpecLike): Promise<unknown>
}

interface WrappedSubprocessState {
  readonly resolvers: Set<RayHomeResolver>
  readonly origSpawn: SubprocessRuntimeLike['spawn']
  readonly origSpawnTerminal: SubprocessRuntimeLike['spawnTerminal']
  options: HostKernelIsolationOptions | undefined
}

interface WrappedShellState {
  readonly resolvers: Set<RayHomeResolver>
  readonly origExecute: ShellExecutorLike['execute']
  options: HostKernelIsolationOptions | undefined
}

const wrappedSubprocesses = new WeakMap<object, WrappedSubprocessState>()
const wrappedShells = new WeakMap<object, WrappedShellState>()

const PROTECTED_DIR_BASENAMES = new Set([
  'kernel',
  'energy',
  'credentials',
  'credentials-keychain',
  'self',
  'life-stream',
  'episodes',
  'ideas',
  'reflections',
  'artifacts',
  'rsi-authorities',
  '.ssh',
  'systemd',
])

function defaultVerifyExec(path: string, platform: NodeJS.Platform): boolean {
  try {
    accessSync(path, platform === 'win32' ? constants.F_OK : constants.X_OK)
    return true
  } catch {
    return false
  }
}

function resolvePathAllowMissingLeafHost(target: string, platform: NodeJS.Platform): string {
  return resolvePathAllowMissingLeaf(target, platform)
}

function resolvePathAllowMissingLeafHostStrict(target: string, platform: NodeJS.Platform): string | undefined {
  return resolvePathAllowMissingLeafStrict(target, platform)
}

function isOverbroadHostRoot(
  candidate: string,
  homeDir: string,
  rayHome: string | undefined,
  dshHome: string,
  platform: NodeJS.Platform,
): boolean {
  return isOverbroadIsolationWritableRoot(candidate, homeDir, rayHome, dshHome, platform)
}

export function resolveRayHostDenyPaths(
  resolvers: ReadonlySet<RayHomeResolver>,
  ctx?: Context,
  options?: HostKernelIsolationOptions,
): string[] {
  let rayHome: string | undefined
  for (const resolver of resolvers) {
    const candidate = resolver()
    if (candidate && typeof candidate === 'string') {
      rayHome = candidate
      break
    }
  }
  const result = resolveUnifiedDenyPaths({
    ...(rayHome !== undefined ? { rayHome } : {}),
    ...(options?.dshHome !== undefined ? { dshHome: options.dshHome } : {}),
    ...(options?.homeDir !== undefined ? { homeDir: options.homeDir } : {}),
    ...(options?.platform !== undefined ? { platform: options.platform } : {}),
    ...(ctx !== undefined ? { ctx } : {}),
    ...(options?.extraDenyPaths !== undefined ? { extraDenyPaths: options.extraDenyPaths } : {}),
  })
  return [...result.denyPaths]
}

export function resolveHostIsolationScope(
  ctx: Context | undefined,
  resolvers: ReadonlySet<RayHomeResolver>,
  input: {
    readonly cwd: string
    readonly options?: HostKernelIsolationOptions
    readonly denyPaths?: readonly string[]
  },
): ResolvedHostWritableScope {
  const options = input.options
  const platform = options?.platform ?? process.platform
  const homeDir = options?.homeDir ?? homedir()
  const dshHome = resolveDshHomeDir(options?.dshHome, homeDir, process.env, platform)

  let rayHome: string | undefined
  for (const resolver of resolvers) {
    const candidate = resolver()
    if (candidate && typeof candidate === 'string') {
      rayHome = candidate
      break
    }
  }
  if (!rayHome && ctx) {
    try {
      const candidate = (ctx.get('assistantPolicy' as never) as { rayHomeDir?: () => string | undefined } | undefined)?.rayHomeDir?.()
      if (candidate && typeof candidate === 'string') rayHome = candidate
    } catch {
      // Ignore unavailable service.
    }
  }

  let sessionId: string | undefined
  let agentHeaderCwd: string | undefined
  let agentSession: unknown
  if (ctx) {
    try {
      const agents = ctx.get('agents' as never) as {
        currentInitiator?: () => { session?: { id?: unknown; header?: { cwd?: unknown } } } | undefined
      } | undefined
      const agent = agents?.currentInitiator?.()
      if (agent?.session?.id !== undefined) {
        sessionId = String(agent.session.id)
      }
      if (typeof agent?.session?.header?.cwd === 'string') {
        agentHeaderCwd = agent.session.header.cwd
      }
      agentSession = agent?.session
    } catch {
      // Ignore unavailable agents service.
    }
  }

  let workerTicket: {
    readonly workspace?: string
    readonly frozenWritableRoots?: readonly string[]
  } | undefined
  let defaultWorkspace: string | undefined
  if (ctx) {
    try {
      const delivery = ctx.get('assistantDelivery' as never) as {
        defaultWorkspaceDir?: () => string | undefined
        workerTicketsRuntime?: () => {
          getTicketBySession?: (sid: string) => {
            workspace?: string
            frozenWritableRoots?: readonly string[]
          } | undefined
        } | undefined
      } | undefined
      defaultWorkspace = delivery?.defaultWorkspaceDir?.()
      if (sessionId) {
        workerTicket = delivery?.workerTicketsRuntime?.()?.getTicketBySession?.(sessionId)
      }
    } catch {
      // Ignore unavailable delivery service.
    }
  }
  if (!defaultWorkspace) {
    const fallbackWorkspace = (platform === 'win32' ? win32 : posix).join(dshHome, 'assistant-workspace')
    if (existsSync(fallbackWorkspace)) {
      defaultWorkspace = fallbackWorkspace
    }
  }

  let turnScope: TurnIsolationScope | undefined
  let kernelExtraRoots: readonly string[] = []
  if (ctx) {
    try {
      const policy = ctx.get('assistantPolicy' as never) as {
        getExtraWritableRoots?: () => readonly string[]
        resolveTurnIsolationScope?: (sid: string | undefined) => TurnIsolationScope | undefined
      } | undefined
      kernelExtraRoots = policy?.getExtraWritableRoots?.() ?? []
      turnScope = policy?.resolveTurnIsolationScope?.(sessionId)
    } catch {
      // Ignore unavailable policy service.
    }
  }

  const registeredWorkspaces: string[] = []
  if (ctx) {
    try {
      const registry = ctx.get('workspaceRegistry' as never) as {
        list?: () => ReadonlyArray<{ path?: unknown }>
      } | undefined
      for (const entry of registry?.list?.() ?? []) {
        if (typeof entry?.path === 'string' && canonicalAbsolutePath(entry.path, platform)) {
          registeredWorkspaces.push(entry.path)
        }
      }
    } catch {
      // Ignore unavailable workspaceRegistry.
    }
  }

  const sandboxPolicyRoots: string[] = []
  if (ctx) {
    try {
      const sandboxPolicy = ctx.get('sandboxPolicy' as never) as {
        resolve?: (req?: { session?: unknown }) => {
          workspaceRoot?: unknown
          additionalWritableRoots?: unknown
        }
      } | undefined
      const resolved = sandboxPolicy?.resolve?.(agentSession !== undefined ? { session: agentSession } : {})
      if (typeof resolved?.workspaceRoot === 'string' && canonicalAbsolutePath(resolved.workspaceRoot, platform)) {
        sandboxPolicyRoots.push(resolved.workspaceRoot)
      }
      if (Array.isArray(resolved?.additionalWritableRoots)) {
        for (const r of resolved.additionalWritableRoots) {
          if (typeof r === 'string' && canonicalAbsolutePath(r, platform)) {
            sandboxPolicyRoots.push(r)
          }
        }
      }
    } catch {
      // Ignore unavailable sandboxPolicy.
    }
  }

  const extraWritableRoots = [
    ...filterKernelExtraWritableRoots(
      [...kernelExtraRoots, ...(options?.extraWritableRoots ?? [])],
      { homeDir, ...(rayHome !== undefined ? { rayHome } : {}), dshHome, platform },
    ),
  ]

  const rayHomeWritableSubtrees = rayHome
    ? [...getRayWritableSubtrees(rayHome)]
    : []

  const cacheDirs = resolveSandboxCacheDirs(rayHome ?? dshHome, platform)
  const tainted = Boolean(turnScope?.tainted)
  const workerFrozen = Boolean(workerTicket?.frozenWritableRoots && workerTicket.frozenWritableRoots.length > 0)
  const boundWorkspace = turnScope?.boundWorkspace ?? workerTicket?.workspace ?? agentHeaderCwd ?? defaultWorkspace

  const workspaceCandidates: string[] = []
  if (tainted) {
    if (boundWorkspace && canonicalAbsolutePath(boundWorkspace, platform)) {
      workspaceCandidates.push(boundWorkspace)
    }
  } else if (workerFrozen) {
    for (const root of workerTicket!.frozenWritableRoots!) {
      if (canonicalAbsolutePath(root, platform)) workspaceCandidates.push(root)
    }
    if (workerTicket?.workspace && canonicalAbsolutePath(workerTicket.workspace, platform)) {
      workspaceCandidates.push(workerTicket.workspace)
    }
  } else {
    const hasConfiguredScope = registeredWorkspaces.length > 0
      || defaultWorkspace !== undefined
      || sandboxPolicyRoots.length > 0
      || agentHeaderCwd !== undefined
    workspaceCandidates.push(
      ...(!hasConfiguredScope ? [input.cwd] : []),
      ...(agentHeaderCwd && canonicalAbsolutePath(agentHeaderCwd, platform) ? [agentHeaderCwd] : []),
      ...registeredWorkspaces,
      ...(defaultWorkspace ? [defaultWorkspace] : []),
      ...sandboxPolicyRoots,
      ...extraWritableRoots,
    )
  }

  const allCandidates = [
    ...workspaceCandidates,
    ...rayHomeWritableSubtrees,
    cacheDirs.tmpDir,
    cacheDirs.cacheRoot,
    ...(tainted || workerFrozen ? [] : extraWritableRoots),
  ]

  const denyPaths = input.denyPaths ?? []
  const writableSet = new Set<string>()
  for (const candidate of allCandidates) {
    if (!canonicalAbsolutePath(candidate, platform)) continue
    if (isOverbroadHostRoot(candidate, homeDir, rayHome, dshHome, platform)) continue
    const resolved = resolvePathAllowMissingLeafHostStrict(candidate, platform)
    if (resolved === undefined) continue
    if (isOverbroadHostRoot(resolved, homeDir, rayHome, dshHome, platform)) continue
    const conflictsDeny = denyPaths.some(denied =>
      isPathWithinOrEqual(candidate, denied, platform)
      || isPathWithinOrEqual(resolved, denied, platform),
    )
    if (conflictsDeny) continue
    writableSet.add(candidate)
    if (canonicalAbsolutePath(resolved, platform)) {
      writableSet.add(resolved)
    }
  }

  const writableRoots = Object.freeze(
    [...writableSet].sort((a, b) => a.length - b.length || a.localeCompare(b)),
  )

  return {
    ...(sessionId !== undefined ? { sessionId } : {}),
    tainted,
    workerFrozen,
    ...(boundWorkspace !== undefined ? { boundWorkspace } : {}),
    registeredWorkspaces: Object.freeze([...new Set(registeredWorkspaces)]),
    ...(defaultWorkspace !== undefined ? { defaultWorkspace } : {}),
    extraWritableRoots: Object.freeze(extraWritableRoots),
    rayHomeWritableSubtrees: Object.freeze(rayHomeWritableSubtrees),
    sandboxTmpDir: cacheDirs.tmpDir,
    sandboxCacheRoot: cacheDirs.cacheRoot,
    writableRoots,
  }
}

function assertNoHostDenyConflict(
  cwd: string,
  executable: string,
  denyPaths: readonly string[],
  platform: NodeJS.Platform,
): void {
  const resolvedCwd = resolvePathAllowMissingLeafHost(cwd, platform)
  const resolvedExec = resolvePathAllowMissingLeafHost(executable, platform)
  for (const denied of denyPaths) {
    if (
      isPathWithinOrEqual(cwd, denied, platform)
      || isPathWithinOrEqual(resolvedCwd, denied, platform)
      || isPathWithinOrEqual(executable, denied, platform)
      || isPathWithinOrEqual(resolvedExec, denied, platform)
    ) {
      throw new Error(`assistant-isolation: host execution targets protected Ray path: ${denied}`)
    }
  }
}

function expandHostDenyPaths(
  paths: readonly string[],
  platform: NodeJS.Platform,
): string[] {
  const set = new Set<string>()
  const addWithSidecars = (p: string): void => {
    set.add(p)
    const lower = p.toLowerCase()
    if (lower.endsWith('.sqlite') || lower.endsWith('.sqlite3') || lower.endsWith('.db')) {
      set.add(`${p}-wal`)
      set.add(`${p}-shm`)
      set.add(`${p}-journal`)
    }
  }
  for (const entry of paths) {
    if (!canonicalAbsolutePath(entry, platform)) continue
    addWithSidecars(entry)
    const resolved = resolvePathAllowMissingLeafHost(entry, platform)
    if (canonicalAbsolutePath(resolved, platform)) {
      addWithSidecars(resolved)
    }
  }
  return [...set].sort((a, b) => a.length - b.length || a.localeCompare(b))
}

function findHostMissingDenyAncestor(
  missingPath: string,
  writableRoots: readonly string[],
  denyRoots: readonly string[],
  maskedDirs: readonly string[],
): string | undefined {
  const broadRoots = new Set<string>()
  for (const r of [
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
  ]) {
    broadRoots.add(r)
    broadRoots.add(resolvePathAllowMissingLeafHost(r, 'linux'))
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

function looksLikeProtectedDir(targetPath: string): boolean {
  const base = posix.basename(targetPath)
  if (PROTECTED_DIR_BASENAMES.has(base)) return true
  if (base.startsWith('.rsi-')) return true
  return false
}

function shellSingleQuote(value: string): string {
  return `'${value.replace(/'/gu, "'\"'\"'")}'`
}

export function wrapHostArgvWithOsIsolation(input: {
  argv: readonly string[]
  cwd: string
  denyPaths: readonly string[]
  writableRoots?: readonly string[]
  sandboxCacheDirs?: SandboxCacheDirs
  allowNetwork?: boolean
  env?: Readonly<Record<string, string | undefined>>
  extraAllowedEnvKeys?: readonly string[]
  isTerminal?: boolean
  options?: HostKernelIsolationOptions
}): { argv: readonly string[]; env: Record<string, string>; cleanup: () => void } {
  if (input.denyPaths.length === 0) {
    throw new Error('assistant-isolation: non-empty denyPaths required for host kernel isolation')
  }
  const options = input.options
  const platform = options?.platform ?? process.platform
  const backend = resolveIsolationBackend(options?.backend ?? 'auto', platform)
  const pathPlatform = backend === 'windows-job' ? 'win32' : backend === 'macos-seatbelt' ? 'darwin' : 'linux'
  const api = pathPlatform === 'win32' ? win32 : posix
  if (input.argv.length === 0 || typeof input.argv[0] !== 'string' || input.argv[0].length === 0) {
    throw new Error('assistant-isolation: host execution requires non-empty argv')
  }
  if (!canonicalAbsolutePath(input.cwd, pathPlatform)) {
    throw new Error(`assistant-isolation: invalid host cwd for isolation: ${input.cwd}`)
  }
  const resolvedCommand = api.isAbsolute(input.argv[0]) ? input.argv[0] : api.resolve(input.cwd, input.argv[0])
  const expandedDenyPaths = expandHostDenyPaths(input.denyPaths, pathPlatform)
  if (expandedDenyPaths.length === 0) {
    throw new Error('assistant-isolation: non-empty canonical denyPaths required for host kernel isolation')
  }
  assertNoHostDenyConflict(input.cwd, resolvedCommand, expandedDenyPaths, pathPlatform)

  const homeDir = options?.homeDir ?? homedir()
  const dshHome = resolveDshHomeDir(options?.dshHome, homeDir, process.env, pathPlatform)
  const sandboxCacheDirs = input.sandboxCacheDirs ?? resolveSandboxCacheDirs(dshHome, pathPlatform)
  const allowNetwork = input.allowNetwork !== false

  const scrubbedEnv = buildSandboxEnvAllowlist({
    platform: pathPlatform,
    homeDir: pathPlatform === 'win32' ? input.cwd : homeDir,
    tmpDir: pathPlatform === 'win32' ? input.cwd : sandboxCacheDirs.tmpDir,
    pathMode: 'host-runtime',
    allowNetwork,
    isTerminal: input.isTerminal === true,
    ...(pathPlatform === 'win32' ? {} : { sandboxCacheDirs }),
    ...(input.extraAllowedEnvKeys !== undefined ? { extraAllowedEnvKeys: input.extraAllowedEnvKeys } : {}),
    env: input.env ?? process.env,
  })

  if (backend === 'linux-native') {
    const bwrap = options?.bwrapPath ?? DEFAULT_BWRAP_PATH
    const verify = options?.verifyExecutable ?? (p => defaultVerifyExec(p, 'linux'))
    if (!canonicalAbsolutePath(bwrap, 'linux') || !verify(bwrap)) {
      throw new Error(`assistant-isolation: bwrap unavailable for host kernel isolation (${bwrap})`)
    }
    if (options?.probeUserns) {
      const probe = options.probeUserns(bwrap)
      if (!probe.available) {
        throw new Error(`assistant-isolation: bwrap userns unavailable (${probe.reason ?? 'failed'}). ${probe.remediation ?? ''}`.trim())
      }
    } else if (!options?.verifyExecutable && process.platform === 'linux') {
      const probe = probeLinuxBwrapUsernsSync(bwrap)
      if (!probe.available) {
        throw new Error(`assistant-isolation: bwrap userns unavailable (${probe.reason ?? 'failed'}). ${probe.remediation ?? ''}`.trim())
      }
    }

    if (process.platform === 'linux') {
      ensureSandboxCacheDirs(sandboxCacheDirs)
    }

    const maskRoot = mkdtempSync(join(tmpdir(), 'ray-host-mask-'))
    chmodSync(maskRoot, 0o700)
    const maskDir = join(maskRoot, 'd')
    const maskFile = join(maskRoot, 'f')
    mkdirSync(maskDir, { mode: 0o555 })
    chmodSync(maskDir, 0o555)
    writeFileSync(maskFile, '', { mode: 0o000 })
    chmodSync(maskFile, 0o000)

    const chdirTarget = resolvePathAllowMissingLeafHost(input.cwd, 'linux')
    const rayHome = options?.rayHome
    const rawWritableCandidates = input.writableRoots !== undefined
      ? [
          sandboxCacheDirs.tmpDir,
          sandboxCacheDirs.cacheRoot,
          ...input.writableRoots,
        ]
      : [
          chdirTarget,
          input.cwd,
          sandboxCacheDirs.tmpDir,
          sandboxCacheDirs.cacheRoot,
        ]
    const writableRootSet = new Set<string>()
    for (const candidate of rawWritableCandidates) {
      if (!canonicalAbsolutePath(candidate, 'linux')) continue
      if (isOverbroadHostRoot(candidate, homeDir, rayHome, dshHome, 'linux')) continue
      const resolved = resolvePathAllowMissingLeafHostStrict(candidate, 'linux')
      if (resolved === undefined) continue
      if (isOverbroadHostRoot(resolved, homeDir, rayHome, dshHome, 'linux')) continue
      if (expandedDenyPaths.some(d => isPathWithinOrEqual(candidate, d, 'linux') || isPathWithinOrEqual(resolved, d, 'linux'))) {
        continue
      }
      if (process.platform === 'linux') {
        try {
          const st = lstatSync(resolved)
          if (!st.isDirectory()) continue
        } catch {
          continue
        }
      }
      writableRootSet.add(resolved)
    }
    const writableRoots = [...writableRootSet].sort((a, b) => a.length - b.length || a.localeCompare(b))

    const args: string[] = [
      '--unshare-user',
      '--unshare-ipc',
      '--unshare-pid',
      ...(allowNetwork ? [] : ['--unshare-net']),
      '--unshare-uts',
      '--unshare-cgroup-try',
      '--die-with-parent',
      ...(!input.isTerminal ? ['--new-session'] : []),
      '--clearenv',
      '--ro-bind', '/', '/',
      '--proc', '/proc',
      ...(input.isTerminal ? ['--dev-bind', '/dev', '/dev'] : ['--dev', '/dev']),
      '--tmpfs', '/dev/shm',
      '--tmpfs', '/tmp',
    ]

    if (
      chdirTarget !== '/tmp'
      && isPathWithinOrEqual(chdirTarget, '/tmp', 'linux')
      && !writableRoots.some(w => isPathWithinOrEqual(chdirTarget, w, 'linux'))
      && (process.platform !== 'linux' || existsSync(chdirTarget))
    ) {
      args.push('--dir', chdirTarget, '--ro-bind', chdirTarget, chdirTarget)
    }

    for (const w of writableRoots) {
      args.push('--dir', w, '--bind', w, w)
    }

    const maskedDirs: string[] = []
    const pendingMasks: Array<{ src: string; dst: string }> = []
    const createdPlaceholders: Array<{ path: string; kind: 'file' | 'dir' }> = []
    const missingAncestors = new Set<string>()
    const visitedTargets = new Set<string>()

    const isInsideWritableRoot = (target: string, realTarget: string): string | undefined => {
      for (const w of writableRoots) {
        if (isPathWithinOrEqual(target, w, 'linux') || isPathWithinOrEqual(realTarget, w, 'linux')) {
          return w
        }
      }
      return undefined
    }

    const maskTarget = (target: string, depth = 0): void => {
      if (depth > 8 || !canonicalAbsolutePath(target, 'linux') || visitedTargets.has(target)) return
      visitedTargets.add(target)
      const realTarget = resolvePathAllowMissingLeafHost(target, 'linux')
      if (realTarget !== target) {
        // Always resolve leaf symlinks AND intermediate symlink parent directories before
        // scheduling any bwrap --ro-bind mount or placeholder creation; mounting onto a path
        // whose ancestor is a symlink causes bwrap to fail with ENOENT.
        maskTarget(realTarget, depth + 1)
        return
      }
      if (maskedDirs.some(dir => isPathWithinOrEqual(target, dir, 'linux') || isPathWithinOrEqual(realTarget, dir, 'linux'))) {
        return
      }

      let info: ReturnType<typeof lstatSync> | undefined
      try {
        info = lstatSync(target)
      } catch {
        info = undefined
      }

      if (!info) {
        const enclosingWritable = isInsideWritableRoot(target, realTarget)
        if (!enclosingWritable) {
          // Under `--ro-bind / /`, missing paths outside all writableRoots are already read-only!
          return
        }
        const parentDir = posix.dirname(target)
        let parentIsDir = false
        try {
          parentIsDir = lstatSync(parentDir).isDirectory()
        } catch {
          parentIsDir = false
        }
        if (parentIsDir) {
          if (looksLikeProtectedDir(target)) {
            try {
              mkdirSync(target, { mode: 0o000 })
              createdPlaceholders.push({ path: target, kind: 'dir' })
            } catch {
              // If already created concurrently, still mask it.
            }
            pendingMasks.push({ src: maskDir, dst: target })
            maskedDirs.push(target)
          } else {
            try {
              const fd = openSync(target, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o000)
              closeSync(fd)
              createdPlaceholders.push({ path: target, kind: 'file' })
            } catch {
              // Ignore EEXIST; still mask with maskFile.
            }
            pendingMasks.push({ src: maskFile, dst: target })
          }
          return
        }

        // Intermediate parent directories don't exist inside writableRoot: create top-most missing dir placeholder
        // strictly inside the writableRoot without locking the writableRoot itself.
        let cursor = parentDir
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
            // Ignore EEXIST.
          }
          pendingMasks.push({ src: maskDir, dst: topMissing })
          maskedDirs.push(topMissing)
          return
        }
        const anc = findHostMissingDenyAncestor(realTarget, writableRoots, expandedDenyPaths, maskedDirs)
        if (anc) missingAncestors.add(anc)
        return
      }

      if (info.isSymbolicLink()) {
        // Resolve symlink target (existing or dangling) and mask the resolved destination;
        // never pass the symlink itself as a --ro-bind target to bwrap.
        if (realTarget !== target) {
          maskTarget(realTarget, depth + 1)
        }
        return
      }

      if (info.isDirectory()) {
        pendingMasks.push({ src: maskDir, dst: target })
        maskedDirs.push(target)
      } else {
        pendingMasks.push({ src: maskFile, dst: target })
      }
    }

    for (const denied of expandedDenyPaths) {
      maskTarget(denied)
    }

    const sortedAncestors = [...missingAncestors].sort((a, b) => a.length - b.length || a.localeCompare(b))
    for (const anc of sortedAncestors) {
      args.push('--ro-bind', anc, anc)
    }
    for (const m of pendingMasks) {
      args.push('--ro-bind', m.src, m.dst)
    }

    for (const [k, v] of Object.entries(scrubbedEnv).sort(([a], [b]) => a.localeCompare(b))) {
      args.push('--setenv', k, v)
    }

    args.push('--chdir', chdirTarget, '--', ...input.argv)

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
      try {
        rmSync(maskRoot, { recursive: true, force: true })
      } catch {
        // Ignore cleanup errors on temp mask root.
      }
    }
    return { argv: [bwrap, ...args], env: scrubbedEnv, cleanup }
  }

  if (backend === 'macos-seatbelt') {
    const sandboxExec = options?.sandboxExecPath ?? DEFAULT_MACOS_SANDBOX_EXEC
    const verify = options?.verifyExecutable ?? (p => defaultVerifyExec(p, 'darwin'))
    if (!canonicalAbsolutePath(sandboxExec, 'darwin') || !verify(sandboxExec)) {
      throw new Error(`assistant-isolation: sandbox-exec unavailable for host kernel isolation (${sandboxExec})`)
    }
    const macRayHome = options?.rayHome
    const macCandidateRoots = input.writableRoots !== undefined
      ? [
          sandboxCacheDirs.tmpDir,
          sandboxCacheDirs.cacheRoot,
          ...input.writableRoots,
        ]
      : [
          input.cwd,
          sandboxCacheDirs.tmpDir,
          sandboxCacheDirs.cacheRoot,
        ]
    const macWritableCandidates: string[] = []
    for (const w of macCandidateRoots) {
      if (!canonicalAbsolutePath(w, 'darwin')) continue
      if (isOverbroadHostRoot(w, homeDir, macRayHome, dshHome, 'darwin')) continue
      const resolvedW = resolvePathAllowMissingLeafHostStrict(w, 'darwin')
      if (resolvedW === undefined) continue
      if (isOverbroadHostRoot(resolvedW, homeDir, macRayHome, dshHome, 'darwin')) continue
      if (expandedDenyPaths.some(d => isPathWithinOrEqual(w, d, 'darwin') || isPathWithinOrEqual(resolvedW, d, 'darwin'))) {
        continue
      }
      macWritableCandidates.push(w)
      if (canonicalAbsolutePath(resolvedW, 'darwin')) {
        macWritableCandidates.push(resolvedW)
      }
    }
    const resolvedCwd = resolvePathAllowMissingLeafHost(input.cwd, 'darwin')
    const cwdAllowedAsFallback = input.writableRoots === undefined
      && !isOverbroadHostRoot(input.cwd, homeDir, macRayHome, dshHome, 'darwin')
      && !isOverbroadHostRoot(resolvedCwd, homeDir, macRayHome, dshHome, 'darwin')
    const profile = buildMacosSeatbeltCommandProfile({
      workspacePath: input.cwd,
      tmpPath: sandboxCacheDirs.tmpDir,
      writablePaths: [...new Set(macWritableCandidates)],
      denyPaths: expandedDenyPaths,
      workspaceWritable: cwdAllowedAsFallback,
      allowNetwork,
      allowDefaultHostAccess: false,
      hostCommandProfile: true,
      isTerminal: input.isTerminal === true,
    })
    return {
      argv: [sandboxExec, '-p', profile, ...input.argv],
      env: scrubbedEnv,
      cleanup: () => {},
    }
  }

  const powershellPath = options?.powershellPath ?? DEFAULT_WINDOWS_POWERSHELL
  const verify = options?.verifyExecutable ?? (p => defaultVerifyExec(p, 'win32'))
  if (!canonicalAbsolutePath(powershellPath, 'win32') || !verify(powershellPath) || !existsSync(WINDOWS_JOB_RUNNER_SCRIPT)) {
    throw new Error(`assistant-isolation: Windows Job runner unavailable for host kernel isolation (${powershellPath})`)
  }
  const hasExplicitCommandPath = api.isAbsolute(input.argv[0]) || input.argv[0].includes('/') || input.argv[0].includes('\\')
  const commandExistsLocally = platform === process.platform && existsSync(resolvedCommand)
  const commandDir = api.dirname(resolvedCommand)
  const winReadOnlyPaths = (hasExplicitCommandPath || commandExistsLocally) && commandDir !== input.cwd
    ? [commandDir]
    : []
  const specRoot = mkdtempSync(join(tmpdir(), 'ray-win-host-'))
  chmodSync(specRoot, 0o700)
  const specPath = join(specRoot, 'spec.json')
  const winRayHome = options?.rayHome
  const winRawCandidates = input.writableRoots !== undefined
    ? [
        sandboxCacheDirs.tmpDir,
        sandboxCacheDirs.cacheRoot,
        ...input.writableRoots,
      ]
    : [input.cwd]
  const winWritablePaths = [...new Set(winRawCandidates)].filter(w =>
    canonicalAbsolutePath(w, 'win32')
    && !isOverbroadHostRoot(w, homeDir, winRayHome, dshHome, 'win32')
    && !expandedDenyPaths.some(d => isPathWithinOrEqual(w, d, 'win32')),
  )
  const spec = buildWindowsJobSpec({
    workspacePath: input.cwd,
    tmpPath: input.cwd,
    argv: input.argv,
    powershellPath,
    networkMode: allowNetwork ? 'outbound-https' : 'none',
    denyPaths: expandedDenyPaths,
    requireDenyPaths: true,
    readOnlyPaths: winReadOnlyPaths,
    writablePaths: winWritablePaths.length > 0 ? winWritablePaths : [sandboxCacheDirs.tmpDir],
    isolationTokenMode: 'restricted-appcontainer',
    env: scrubbedEnv,
    deadline: Date.now() + 300_000,
    timeoutMs: 300_000,
    maxOutputBytes: 4 * 1024 * 1024,
  })
  writeFileSync(specPath, JSON.stringify(spec), { encoding: 'utf8', mode: 0o600 })
  const invocation = buildWindowsJobRunnerInvocation(specPath, powershellPath)
  let cleaned = false
  return {
    argv: [invocation.command, ...invocation.args, '-Passthrough'],
    env: scrubbedEnv,
    cleanup: () => {
      if (cleaned) return
      cleaned = true
      try {
        rmSync(specRoot, { recursive: true, force: true })
      } catch {
        // Ignore cleanup errors on temp Windows host spec root.
      }
    },
  }
}

export function installRayHostKernelIsolation(
  ctx: Context,
  resolveRayHome: RayHomeResolver,
  options?: HostKernelIsolationOptions,
): () => void {
  const registeredResolvers: Array<{ target: Set<RayHomeResolver> }> = []
  let active = true

  const buildWrappedInput = (
    resolvers: ReadonlySet<RayHomeResolver>,
    cwd: string,
    opts: HostKernelIsolationOptions | undefined,
    env: NodeJS.ProcessEnv | undefined,
    isTerminal: boolean,
  ) => {
    const denyPaths = resolveRayHostDenyPaths(resolvers, ctx, opts)
    const scope = resolveHostIsolationScope(ctx, resolvers, {
      cwd,
      ...(opts !== undefined ? { options: opts } : {}),
      denyPaths,
    })
    const pathPlatform = opts?.platform ?? process.platform
    const dshHome = resolveDshHomeDir(opts?.dshHome, opts?.homeDir ?? homedir(), process.env, pathPlatform)
    let rayHome: string | undefined
    for (const r of resolvers) {
      const c = r()
      if (c && typeof c === 'string') { rayHome = c; break }
    }
    if (!rayHome && ctx) {
      try {
        const candidate = (ctx.get('assistantPolicy' as never) as { rayHomeDir?: () => string | undefined } | undefined)?.rayHomeDir?.()
        if (candidate && typeof candidate === 'string') rayHome = candidate
      } catch {
        // Ignore unavailable service.
      }
    }
    const sandboxCacheDirs = resolveSandboxCacheDirs(rayHome ?? dshHome, pathPlatform)
    const effectiveOptions: HostKernelIsolationOptions | undefined = rayHome !== undefined || opts !== undefined
      ? {
          ...opts,
          ...(rayHome !== undefined ? { rayHome } : {}),
        }
      : undefined
    return {
      denyPaths,
      writableRoots: scope.writableRoots,
      sandboxCacheDirs,
      allowNetwork: !scope.tainted,
      isTerminal,
      env: env ?? process.env,
      ...(effectiveOptions !== undefined ? { options: effectiveOptions } : {}),
    }
  }

  const attachSubprocess = (innerCtx: Context): void => {
    if (!active) return
    const runtime = innerCtx.get('subprocess' as never) as SubprocessRuntimeLike | undefined
    if (!runtime || typeof runtime.spawn !== 'function') return
    let state = wrappedSubprocesses.get(runtime)
    if (!state) {
      const origSpawn = runtime.spawn.bind(runtime)
      const origSpawnTerminal = runtime.spawnTerminal.bind(runtime)
      const resolvers = new Set<RayHomeResolver>()
      state = { resolvers, origSpawn, origSpawnTerminal, options }
      wrappedSubprocesses.set(runtime, state)

      runtime.spawn = (spec: SubprocessSpawnSpecLike): SubprocessHandleLike => {
        if (state!.resolvers.size === 0) {
          return state!.origSpawn(spec)
        }
        const prepared = buildWrappedInput(state!.resolvers, spec.cwd, state!.options, spec.env, false)
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: spec.argv,
          cwd: spec.cwd,
          ...prepared,
        })
        try {
          const handle = state!.origSpawn({ ...spec, argv: wrapped.argv, env: wrapped.env })
          const runCleanup = (): void => {
            try {
              wrapped.cleanup()
            } catch {
              // Best-effort mask cleanup.
            }
          }
          void handle.done.then(runCleanup, runCleanup)
          return handle
        } catch (error) {
          wrapped.cleanup()
          throw error
        }
      }

      runtime.spawnTerminal = async (spec: SubprocessTerminalSpecLike): Promise<SubprocessHandleLike> => {
        if (state!.resolvers.size === 0) {
          return await state!.origSpawnTerminal(spec)
        }
        const prepared = buildWrappedInput(state!.resolvers, spec.cwd, state!.options, spec.env, true)
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: spec.argv,
          cwd: spec.cwd,
          ...prepared,
        })
        try {
          const handle = await state!.origSpawnTerminal({ ...spec, argv: wrapped.argv, env: wrapped.env })
          const runCleanup = (): void => {
            try {
              wrapped.cleanup()
            } catch {
              // Best-effort mask cleanup.
            }
          }
          void handle.done.then(runCleanup, runCleanup)
          return handle
        } catch (error) {
          wrapped.cleanup()
          throw error
        }
      }
    } else if (options !== undefined) {
      state.options = options
    }
    if (!state.resolvers.has(resolveRayHome)) {
      state.resolvers.add(resolveRayHome)
      registeredResolvers.push({ target: state.resolvers })
    }
  }

  const attachShell = (innerCtx: Context): void => {
    if (!active) return
    const shell = innerCtx.get('shell' as never) as ShellExecutorLike | undefined
    if (!shell || typeof shell.execute !== 'function') return
    let state = wrappedShells.get(shell)
    if (!state) {
      const origExecute = shell.execute.bind(shell)
      const resolvers = new Set<RayHomeResolver>()
      state = { resolvers, origExecute, options }
      wrappedShells.set(shell, state)

      shell.execute = async (spec: ShellExecSpecLike): Promise<unknown> => {
        // When ctx.subprocess is present or all isolation installers are disposed, pass through.
        if (state!.resolvers.size === 0 || innerCtx.get('subprocess' as never)) {
          return await state!.origExecute(spec)
        }
        const prepared = buildWrappedInput(state!.resolvers, spec.workdir, state!.options, undefined, false)
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: ['/bin/sh', '-c', spec.command],
          cwd: spec.workdir,
          ...prepared,
        })
        const wrappedCmd = wrapped.argv.map(shellSingleQuote).join(' ')
        try {
          const handle = await state!.origExecute({ ...spec, command: wrappedCmd })
          const done = (handle as { done?: Promise<unknown> } | undefined)?.done
          const runCleanup = (): void => {
            try {
              wrapped.cleanup()
            } catch {
              // Best-effort mask cleanup.
            }
          }
          if (done && typeof done.then === 'function') {
            void done.then(runCleanup, runCleanup)
          } else {
            runCleanup()
          }
          return handle
        } catch (error) {
          wrapped.cleanup()
          throw error
        }
      }
    } else if (options !== undefined) {
      state.options = options
    }
    if (!state.resolvers.has(resolveRayHome)) {
      state.resolvers.add(resolveRayHome)
      registeredResolvers.push({ target: state.resolvers })
    }
  }

  attachSubprocess(ctx)
  attachShell(ctx)
  ctx.inject(['subprocess' as never], attachSubprocess)
  ctx.inject(['shell' as never], attachShell)

  const dispose = (): void => {
    active = false
    for (const entry of registeredResolvers) {
      entry.target.delete(resolveRayHome)
    }
    registeredResolvers.length = 0
  }
  ctx.effect(() => dispose, 'assistant-isolation.host-kernel-isolation')
  return dispose
}
