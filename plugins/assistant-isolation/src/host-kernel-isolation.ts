import {
  filterKernelExtraWritableRoots,
  getRayWritableSubtrees,
  isOverbroadIsolationWritableRoot,
  type ResolvedHostWritableScope,
  type TurnIsolationScope,
} from '@dsh-ray/assistant-growth-contract'
import { symbols, type Context } from '@deepseek-ai/cordis'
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
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  rmdirSync,
  unlinkSync,
  writeFileSync,
  type Dirent,
} from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { join, posix, win32 } from 'node:path'
import {
  createPathResolveCache,
  resolveDshHomeDir,
  resolvePathAllowMissingLeaf,
  resolvePathAllowMissingLeafStrict,
  resolveUnifiedDenyPaths,
  type PathResolveCache,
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

export type IsolationSandboxMode = 'read-only' | 'workspace-write' | 'danger-full-access'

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
  readonly extraAllowedEnvKeys?: readonly string[]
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

interface InstallerEntry {
  readonly resolve: RayHomeResolver
  readonly options: HostKernelIsolationOptions | undefined
}

interface WrappedSubprocessState {
  readonly rawTarget: object
  readonly entries: Set<InstallerEntry>
  readonly hadOwnSpawn: boolean
  readonly origSpawn: SubprocessRuntimeLike['spawn']
  readonly wrappedSpawn: SubprocessRuntimeLike['spawn']
  readonly hadOwnSpawnTerminal: boolean
  readonly origSpawnTerminal: SubprocessRuntimeLike['spawnTerminal'] | undefined
  readonly wrappedSpawnTerminal: SubprocessRuntimeLike['spawnTerminal'] | undefined
}

interface WrappedShellState {
  readonly rawTarget: object
  readonly entries: Set<InstallerEntry>
  readonly hadOwnExecute: boolean
  readonly origExecute: ShellExecutorLike['execute']
  readonly wrappedExecute: ShellExecutorLike['execute']
}

const RAY_ISOLATION_WRAPPED_SYM = Symbol.for('dsh-ray.host-kernel-isolation.wrapped')
const RAY_ISOLATION_SUBPROCESS_STATE_SYM = Symbol.for('dsh-ray.host-kernel-isolation.subprocess-state')
const RAY_ISOLATION_SHELL_STATE_SYM = Symbol.for('dsh-ray.host-kernel-isolation.shell-state')

const wrappedSubprocesses = new WeakMap<object, WrappedSubprocessState>()
const wrappedShells = new WeakMap<object, WrappedShellState>()

function unwrapCordisServiceTarget<T extends object>(value: T): T {
  let cur: unknown = value
  const seen = new Set<unknown>()
  while (cur !== null && typeof cur === 'object' && !seen.has(cur)) {
    seen.add(cur)
    const orig = (cur as Record<symbol, unknown>)[symbols.original]
    if (orig === undefined || orig === null || typeof orig !== 'object' || orig === cur) break
    cur = orig
  }
  return cur as T
}

function resolveActiveIsolationConfig(entries: ReadonlySet<InstallerEntry>): {
  resolvers: Set<RayHomeResolver>
  options: HostKernelIsolationOptions | undefined
} {
  const resolvers = new Set<RayHomeResolver>()
  let effectiveOptions: HostKernelIsolationOptions | undefined
  for (const entry of entries) {
    resolvers.add(entry.resolve)
    if (entry.options !== undefined) {
      effectiveOptions = entry.options
    }
  }
  return { resolvers, options: effectiveOptions }
}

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
  'rsi-coordinators',
  '.dsh-ray-upgrade-backups',
  'lark-business',
  '.ssh',
  'systemd',
])

const LARK_BUSINESS_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/u
const LARK_BUSINESS_REVISION_RE = /^[A-Fa-f0-9]{8}-[A-Fa-f0-9]{4}-[A-Fa-f0-9]{4}-[A-Fa-f0-9]{4}-[A-Fa-f0-9]{12}$/u
const LARK_BUSINESS_BINDING_SIZE_LIMIT = 256 * 1024
const LARK_BUSINESS_ALLOWED_ENV_KEYS = [
  'LARKSUITE_CLI_CONFIG_DIR',
  'LARKSUITE_CLI_DATA_DIR',
  'LARKSUITE_CLI_NO_UPDATE_NOTIFIER',
  'LARKSUITE_CLI_NO_SKILLS_NOTIFIER',
] as const

interface ActiveLarkBusinessBinding {
  readonly id: string
  readonly revision: string
  readonly configDir: string
  readonly dataDir: string
  readonly realConfigDir: string
  readonly realDataDir: string
}

function hostPathCompareKey(target: string, platform: NodeJS.Platform): string {
  if (platform === 'win32') {
    return win32.resolve(target).toLowerCase()
  }
  return target
}

function samePlatformPath(left: string, right: string, platform: NodeJS.Platform): boolean {
  return hostPathCompareKey(left, platform) === hostPathCompareKey(right, platform)
}

function discoverActiveLarkBusinessBindings(
  dshHomes: readonly string[],
  platform: NodeJS.Platform,
): ActiveLarkBusinessBinding[] {
  if ((platform === 'win32') !== (process.platform === 'win32')) return []
  const pathApi = platform === 'win32' ? win32 : posix
  const seenRoots = new Set<string>()
  const bindings: ActiveLarkBusinessBinding[] = []

  for (const dh of dshHomes) {
    if (!canonicalAbsolutePath(dh, platform)) continue
    const lbRoot = pathApi.join(dh, 'lark-business')
    let realLbRoot: string
    try {
      const rootStat = lstatSync(lbRoot)
      if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) continue
      realLbRoot = realpathSync(lbRoot)
    } catch {
      continue
    }
    if (seenRoots.has(realLbRoot)) continue
    seenRoots.add(realLbRoot)

    let idEntries: Dirent[]
    try {
      idEntries = readdirSync(lbRoot, { withFileTypes: true })
    } catch {
      continue
    }
    for (const idEntry of idEntries) {
      if (idEntry.isSymbolicLink() || !idEntry.isDirectory() || !LARK_BUSINESS_ID_RE.test(idEntry.name)) {
        continue
      }
      const idDir = pathApi.join(lbRoot, idEntry.name)
      const activePath = pathApi.join(idDir, 'active.json')
      let parsed: unknown
      try {
        const activeStat = lstatSync(activePath)
        if (activeStat.isSymbolicLink() || !activeStat.isFile() || activeStat.size > LARK_BUSINESS_BINDING_SIZE_LIMIT) {
          continue
        }
        parsed = JSON.parse(readFileSync(activePath, 'utf8'))
      } catch {
        continue
      }
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) continue
      const rec = parsed as Record<string, unknown>
      if (rec['schema'] !== 1 || typeof rec['revision'] !== 'string' || !LARK_BUSINESS_REVISION_RE.test(rec['revision'])) {
        continue
      }
      const revision = rec['revision']
      const revDir = pathApi.join(idDir, revision)
      const configDir = pathApi.join(revDir, 'config')
      const dataDir = pathApi.join(revDir, 'data')
      try {
        const revStat = lstatSync(revDir)
        const cfgStat = lstatSync(configDir)
        const dataStat = lstatSync(dataDir)
        if (
          revStat.isSymbolicLink() || !revStat.isDirectory()
          || cfgStat.isSymbolicLink() || !cfgStat.isDirectory()
          || dataStat.isSymbolicLink() || !dataStat.isDirectory()
        ) {
          continue
        }
        const realConfigDir = realpathSync(configDir)
        const realDataDir = realpathSync(dataDir)
        if (
          !isPathWithinOrEqual(realConfigDir, realLbRoot, platform)
          || !isPathWithinOrEqual(realDataDir, realLbRoot, platform)
        ) {
          continue
        }
        bindings.push({
          id: idEntry.name,
          revision,
          configDir,
          dataDir,
          realConfigDir,
          realDataDir,
        })
      } catch {
        continue
      }
    }
  }
  return bindings
}

function resolveRequestedLarkBusinessBinding(input: {
  readonly dshHomes: readonly string[]
  readonly platform: NodeJS.Platform
  readonly tainted: boolean
  readonly argv: readonly string[]
  readonly shellCommand?: string
  readonly env?: NodeJS.ProcessEnv
}): { readonly dirs: readonly string[]; readonly envTriggered: boolean } {
  if (input.tainted) return { dirs: [], envTriggered: false }
  const bindings = discoverActiveLarkBusinessBindings(input.dshHomes, input.platform)
  if (bindings.length === 0) return { dirs: [], envTriggered: false }

  const pathApi = input.platform === 'win32' ? win32 : posix
  const matchesEnvPath = (raw: string | undefined, cand: string, real: string): boolean => {
    if (typeof raw !== 'string' || raw.length === 0 || raw.includes('\0')) return false
    if (input.platform !== 'win32' && raw.includes('\\')) return false
    if (!pathApi.isAbsolute(raw)) return false
    const norm = pathApi.resolve(raw)
    if (!canonicalAbsolutePath(norm, input.platform)) return false
    const resolved = resolvePathAllowMissingLeafHost(norm, input.platform)
    return (
      samePlatformPath(norm, cand, input.platform)
      || samePlatformPath(norm, real, input.platform)
      || samePlatformPath(resolved, cand, input.platform)
      || samePlatformPath(resolved, real, input.platform)
    )
  }

  const commandText = [input.shellCommand, ...input.argv]
    .filter((part): part is string => typeof part === 'string' && part.length > 0)
    .join('\n')
  const hasCliEnvMention =
    commandText.includes('LARKSUITE_CLI_CONFIG_DIR')
    || commandText.includes('LARKSUITE_CLI_DATA_DIR')

  const envConfig = input.env?.['LARKSUITE_CLI_CONFIG_DIR']
  const envData = input.env?.['LARKSUITE_CLI_DATA_DIR']
  const dirs = new Set<string>()
  let envTriggered = false

  for (const binding of bindings) {
    const matchedByEnv =
      matchesEnvPath(envConfig, binding.configDir, binding.realConfigDir)
      || matchesEnvPath(envData, binding.dataDir, binding.realDataDir)
    const matchedByCommand =
      hasCliEnvMention
      && commandText.includes(binding.id)
      && commandText.includes(binding.revision)
    if (matchedByEnv || matchedByCommand) {
      dirs.add(binding.configDir)
      dirs.add(binding.dataDir)
      if (matchedByEnv) envTriggered = true
    }
  }

  return { dirs: [...dirs], envTriggered }
}

function filterVerifiedActiveLarkBusinessDirs(
  requested: readonly string[] | undefined,
  dshHomes: readonly string[],
  expandedDenyPaths: readonly string[],
  platform: NodeJS.Platform,
): string[] {
  if (!requested || requested.length === 0) return []
  const bindings = discoverActiveLarkBusinessBindings(dshHomes, platform)
  if (bindings.length === 0) return []

  const pathApi = platform === 'win32' ? win32 : posix
  const requestedNorm = new Set<string>()
  for (const r of requested) {
    if (typeof r !== 'string' || r.length === 0 || r.includes('\0')) continue
    if (platform !== 'win32' && r.includes('\\')) continue
    if (!pathApi.isAbsolute(r)) continue
    const norm = pathApi.resolve(r)
    if (!canonicalAbsolutePath(norm, platform)) continue
    requestedNorm.add(hostPathCompareKey(norm, platform))
    const resolved = resolvePathAllowMissingLeafHostStrict(norm, platform)
    if (resolved !== undefined) requestedNorm.add(hostPathCompareKey(resolved, platform))
  }

  const out = new Set<string>()
  for (const binding of bindings) {
    const matchesConfig =
      requestedNorm.has(hostPathCompareKey(binding.configDir, platform))
      || requestedNorm.has(hostPathCompareKey(binding.realConfigDir, platform))
    const matchesData =
      requestedNorm.has(hostPathCompareKey(binding.dataDir, platform))
      || requestedNorm.has(hostPathCompareKey(binding.realDataDir, platform))
    if (!matchesConfig && !matchesData) continue
    for (const dir of [binding.realConfigDir, binding.realDataDir]) {
      if (expandedDenyPaths.some(d => isPathWithinOrEqual(dir, d, platform))) {
        continue
      }
      out.add(dir)
    }
  }
  return [...out]
}

function mergeSubprocessEnv(
  parentEnv: NodeJS.ProcessEnv,
  overrideEnv: NodeJS.ProcessEnv | undefined,
  platform: NodeJS.Platform,
): NodeJS.ProcessEnv {
  if (!overrideEnv) return parentEnv
  const merged: NodeJS.ProcessEnv = { ...parentEnv }
  for (const [key, value] of Object.entries(overrideEnv)) {
    if (platform === 'win32') {
      const upper = key.toUpperCase()
      for (const existing of Object.keys(merged)) {
        if (existing.toUpperCase() === upper) {
          delete merged[existing]
        }
      }
    }
    if (value === undefined) {
      delete merged[key]
    } else {
      merged[key] = value
    }
  }
  return merged
}

function resolveInvocationTaintedFlag(ctx: Context | undefined): boolean {
  if (!ctx) return false
  let sessionId: string | undefined
  try {
    const agents = ctx.get('agents' as never) as {
      currentInitiator?: () => { session?: { id?: unknown } } | undefined
    } | undefined
    const id = agents?.currentInitiator?.()?.session?.id
    if (id !== undefined) sessionId = String(id)
  } catch {
    // Ignore unavailable agents service.
  }
  let policy: {
    resolveTurnIsolationScope?: (sid: string | undefined) => TurnIsolationScope | undefined
  } | undefined
  try {
    policy = ctx.get('assistantPolicy' as never) as typeof policy
  } catch {
    return false
  }
  if (typeof policy?.resolveTurnIsolationScope !== 'function') return false
  try {
    return Boolean(policy.resolveTurnIsolationScope(sessionId)?.tainted)
  } catch {
    return true
  }
}

function parseSandboxModeValue(value: unknown): IsolationSandboxMode | undefined {
  if (value === 'read-only' || value === 'workspace-write' || value === 'danger-full-access') {
    return value
  }
  return undefined
}

function mapPresetNameToSandboxMode(
  presetName: unknown,
  permissionPresets?: {
    resolve?: (name: string) => { sandbox?: unknown } | undefined
  },
): IsolationSandboxMode | undefined {
  if (typeof presetName !== 'string' || presetName.length === 0) return undefined
  const direct = parseSandboxModeValue(presetName)
  if (direct !== undefined) return direct
  if (presetName === 'auto') return 'danger-full-access'
  try {
    return parseSandboxModeValue(permissionPresets?.resolve?.(presetName)?.sandbox)
  } catch {
    return undefined
  }
}

export function resolveInvocationSandboxMode(
  ctx: Context | undefined,
  agentSession?: unknown,
): IsolationSandboxMode | undefined {
  if (!ctx) return undefined
  let permissionPresets: {
    current?: (session: unknown) => string
    resolve?: (name: string) => { sandbox?: unknown } | undefined
    defaultPreset?: unknown
  } | undefined
  try {
    permissionPresets = ctx.get('permissionPresets' as never) as typeof permissionPresets
  } catch {
    // Ignore unavailable permissionPresets service.
  }

  const sessionObj = agentSession as {
    snapshotEvents?: () => ReadonlyArray<{ type?: unknown; data?: Record<string, unknown> }>
  } | undefined
  if (typeof sessionObj?.snapshotEvents === 'function') {
    try {
      const events = sessionObj.snapshotEvents()
      for (let i = events.length - 1; i >= 0; i -= 1) {
        const ev = events[i]
        if (ev?.type === 'sandbox/mode') {
          const mode = parseSandboxModeValue(ev.data?.['mode'])
          if (mode !== undefined) return mode
        } else if (ev?.type === 'permission/preset') {
          const mapped = mapPresetNameToSandboxMode(ev.data?.['preset'], permissionPresets)
          if (mapped !== undefined) return mapped
        }
      }
    } catch {
      // Ignore malformed session snapshotEvents.
    }
  }

  if (agentSession !== undefined && typeof permissionPresets?.current === 'function') {
    try {
      const currentPreset = permissionPresets.current(agentSession)
      const mapped = mapPresetNameToSandboxMode(currentPreset, permissionPresets)
      if (mapped !== undefined) return mapped
    } catch {
      // Ignore unprojected or mock sessions.
    }
  }

  const defaultPresetMode = mapPresetNameToSandboxMode(permissionPresets?.defaultPreset, permissionPresets)
  if (defaultPresetMode !== undefined) return defaultPresetMode

  try {
    const shell = ctx.get('shell' as never) as { sandboxMode?: unknown } | undefined
    const shellMode = parseSandboxModeValue(shell?.sandboxMode)
    if (shellMode !== undefined) return shellMode
  } catch {
    // Ignore unavailable shell service.
  }

  try {
    const sandboxPolicy = ctx.get('sandboxPolicy' as never) as {
      resolve?: (req?: { session?: unknown }) => { mode?: unknown } | undefined
    } | undefined
    const resolvedMode = parseSandboxModeValue(
      sandboxPolicy?.resolve?.(agentSession !== undefined ? { session: agentSession } : {})?.mode,
    )
    if (resolvedMode !== undefined) return resolvedMode
  } catch {
    // Ignore unavailable sandboxPolicy service.
  }

  return undefined
}

function defaultVerifyExec(path: string, platform: NodeJS.Platform): boolean {
  try {
    accessSync(path, platform === 'win32' ? constants.F_OK : constants.X_OK)
    return true
  } catch {
    return false
  }
}

function resolvePathAllowMissingLeafHost(
  target: string,
  platform: NodeJS.Platform,
  cache?: PathResolveCache,
): string {
  return resolvePathAllowMissingLeaf(target, platform, 0, cache)
}

function resolvePathAllowMissingLeafHostStrict(
  target: string,
  platform: NodeJS.Platform,
  cache?: PathResolveCache,
): string | undefined {
  return resolvePathAllowMissingLeafStrict(target, platform, 0, undefined, cache)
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

/**
 * Whether this argv is the macOS Computer Use provider's trusted native helper launch
 * (`dsh-cua-native --ensure-shared ... --runtime-directory /tmp/dsh-cua-<uid>`).
 *
 * The helper must run outside the host seatbelt: besides its `/tmp/dsh-cua-<uid>` runtime
 * directory it writes its installation and lock files under `~/Library/Application Support`
 * and uses LaunchServices (NSWorkspace) to start the `--serve` Helper application. Wrapping
 * it denies those writes (EPERM) or the launch itself, and every Computer Use call then
 * fails with `NATIVE_IO` / `NATIVE_STARTUP`. The match is exact — executable name, the
 * shared-helper mode flag and a `/tmp/dsh-cua-` runtime directory — and only the wrapper
 * pass-through is special; it never widens the sandbox for any other command.
 * @param argv - The spawn argv being considered for host isolation.
 * @returns True only for the Computer Use native helper's shared-helper launch.
 */
const CUA_HELPER_EXECUTABLE_PATTERNS = [
  /\/Library\/Application Support\/DeepSeek Harness\/Computer Use\/[0-9a-f]{64}\/DSH Computer Use(?: Dev)?\.app\/Contents\/MacOS\/dsh-cua-native$/u,
  /\/node_modules\/@deepseek-ai\/dsh-cua-macos\/native\/bin\/darwin-(?:arm64|x64)\/[0-9a-f]{64}\/DSH Computer Use(?: Dev)?\.app\/Contents\/MacOS\/dsh-cua-native$/u,
  /\/dsh-cua-macos\/native\/\.build\/prepared\/(?:arm64|x64)\/[0-9a-f]{64}\/DSH Computer Use Dev\.app\/Contents\/MacOS\/dsh-cua-native$/u,
]

function isTrustedCuaHelperExecutable(program: string): boolean {
  return posix.isAbsolute(program) && posix.normalize(program) === program
    && CUA_HELPER_EXECUTABLE_PATTERNS.some(pattern => pattern.test(program))
}

export function isCuaNativeHelperSpawn(argv: readonly string[], platform: NodeJS.Platform = process.platform): boolean {
  if (platform !== 'darwin' || argv.length !== 8) return false
  const [program, mode, keyFlag, runtimeKey, directoryFlag, runtimeDirectory, timeoutFlag, timeout] = argv
  if (program === undefined || !isTrustedCuaHelperExecutable(program)) return false
  if (mode !== '--ensure-shared' || keyFlag !== '--runtime-key' || directoryFlag !== '--runtime-directory' || timeoutFlag !== '--startup-timeout-ms') return false
  if (runtimeKey === undefined || !/^[0-9a-f]{64}$/u.test(runtimeKey)) return false
  const uid = typeof process.getuid === 'function' ? process.getuid() : -1
  if (runtimeDirectory !== `/tmp/dsh-cua-${uid}`) return false
  return timeout !== undefined && /^[1-9][0-9]*$/u.test(timeout)
}

export function resolveRayHostDenyPaths(
  resolvers: ReadonlySet<RayHomeResolver>,
  ctx?: Context,
  options?: HostKernelIsolationOptions,
  excludePaths?: readonly string[],
  resolveCache?: PathResolveCache,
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
    ...(excludePaths !== undefined && excludePaths.length > 0 ? { excludePaths } : {}),
    ...(resolveCache !== undefined ? { resolveCache } : {}),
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
    readonly resolveCache?: PathResolveCache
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
  let turnScopeLookupFailed = false
  let kernelExtraRoots: readonly string[] = []
  if (ctx) {
    let policy: {
      getExtraWritableRoots?: () => readonly string[]
      resolveTurnIsolationScope?: (sid: string | undefined) => TurnIsolationScope | undefined
    } | undefined
    try {
      policy = ctx.get('assistantPolicy' as never) as typeof policy
    } catch {
      // Ignore unavailable policy service.
    }
    try {
      kernelExtraRoots = policy?.getExtraWritableRoots?.() ?? []
    } catch {
      // Ignore extraWritableRoots lookup failures.
    }
    if (typeof policy?.resolveTurnIsolationScope === 'function') {
      try {
        turnScope = policy.resolveTurnIsolationScope(sessionId)
      } catch {
        turnScopeLookupFailed = true
      }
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
  const tainted = Boolean(turnScope?.tainted) || turnScopeLookupFailed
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
  const resolveCache = input.resolveCache
  const writableSet = new Set<string>()
  for (const candidate of allCandidates) {
    if (!canonicalAbsolutePath(candidate, platform)) continue
    if (isOverbroadHostRoot(candidate, homeDir, rayHome, dshHome, platform)) continue
    const resolved = resolvePathAllowMissingLeafHostStrict(candidate, platform, resolveCache)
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
  cache?: PathResolveCache,
): void {
  const resolvedCwd = resolvePathAllowMissingLeafHost(cwd, platform, cache)
  const resolvedExec = resolvePathAllowMissingLeafHost(executable, platform, cache)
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
  cache?: PathResolveCache,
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
    const resolved = resolvePathAllowMissingLeafHost(entry, platform, cache)
    if (resolved !== entry && canonicalAbsolutePath(resolved, platform)) {
      addWithSidecars(resolved)
    }
  }
  return [...set].sort((a, b) => a.length - b.length || (a < b ? -1 : a > b ? 1 : 0))
}

function isInsidePosixDirSet(target: string, dirSet: ReadonlySet<string>): boolean {
  if (dirSet.size === 0) return false
  if (dirSet.has(target)) return true
  let idx = target.lastIndexOf('/')
  while (idx > 0) {
    if (dirSet.has(target.slice(0, idx))) return true
    idx = target.lastIndexOf('/', idx - 1)
  }
  return dirSet.has('/')
}

function findHostMissingDenyAncestor(
  missingPath: string,
  writableRoots: readonly string[],
  denyRoots: readonly string[],
  maskedDirs: readonly string[],
  cache?: PathResolveCache,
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
    broadRoots.add(resolvePathAllowMissingLeafHost(r, 'linux', cache))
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
  activeLarkBusinessDirs?: readonly string[]
  sandboxCacheDirs?: SandboxCacheDirs
  allowNetwork?: boolean
  env?: Readonly<Record<string, string | undefined>>
  extraAllowedEnvKeys?: readonly string[]
  isTerminal?: boolean
  options?: HostKernelIsolationOptions
  resolveCache?: PathResolveCache
}): { argv: readonly string[]; env: Record<string, string>; cleanup: () => void } {
  if (input.denyPaths.length === 0) {
    throw new Error('assistant-isolation: non-empty denyPaths required for host kernel isolation')
  }
  const options = input.options
  const platform = options?.platform ?? process.platform
  const backend = resolveIsolationBackend(options?.backend ?? 'auto', platform)
  const pathPlatform = backend === 'windows-job' ? 'win32' : backend === 'macos-seatbelt' ? 'darwin' : 'linux'
  const api = pathPlatform === 'win32' ? win32 : posix
  const resolveCache = input.resolveCache ?? createPathResolveCache()
  if (input.argv.length === 0 || typeof input.argv[0] !== 'string' || input.argv[0].length === 0) {
    throw new Error('assistant-isolation: host execution requires non-empty argv')
  }
  if (!canonicalAbsolutePath(input.cwd, pathPlatform)) {
    throw new Error(`assistant-isolation: invalid host cwd for isolation: ${input.cwd}`)
  }
  const resolvedCommand = api.isAbsolute(input.argv[0]) ? input.argv[0] : api.resolve(input.cwd, input.argv[0])
  const homeDir = options?.homeDir ?? homedir()
  const dshHome = resolveDshHomeDir(options?.dshHome, homeDir, process.env, pathPlatform)
  const fallbackDshHome = api.join(homeDir, '.dsh')
  const dshHomes = dshHome === fallbackDshHome ? [dshHome] : [dshHome, fallbackDshHome]
  const sandboxCacheDirs = input.sandboxCacheDirs ?? resolveSandboxCacheDirs(dshHome, pathPlatform)
  const allowNetwork = input.allowNetwork !== false
  const blockedLarkDirsWhenOffline = !allowNetwork && input.activeLarkBusinessDirs && input.activeLarkBusinessDirs.length > 0
    ? filterVerifiedActiveLarkBusinessDirs(input.activeLarkBusinessDirs, dshHomes, [], pathPlatform)
    : []
  const expandedDenyPaths = expandHostDenyPaths(
    blockedLarkDirsWhenOffline.length > 0 ? [...input.denyPaths, ...blockedLarkDirsWhenOffline] : input.denyPaths,
    pathPlatform,
    resolveCache,
  )
  if (expandedDenyPaths.length === 0) {
    throw new Error('assistant-isolation: non-empty canonical denyPaths required for host kernel isolation')
  }
  assertNoHostDenyConflict(input.cwd, resolvedCommand, expandedDenyPaths, pathPlatform, resolveCache)

  const verifiedActiveLarkDirs = allowNetwork
    ? filterVerifiedActiveLarkBusinessDirs(
        input.activeLarkBusinessDirs,
        dshHomes,
        expandedDenyPaths,
        pathPlatform,
      )
    : []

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

    const chdirTarget = resolvePathAllowMissingLeafHost(input.cwd, 'linux', resolveCache)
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
      const resolved = resolvePathAllowMissingLeafHostStrict(candidate, 'linux', resolveCache)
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
    for (const larkDir of verifiedActiveLarkDirs) {
      if (process.platform === 'linux') {
        try {
          const st = lstatSync(larkDir)
          if (!st.isDirectory()) continue
        } catch {
          continue
        }
      }
      writableRootSet.add(larkDir)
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
    const maskedDirSet = new Set<string>()
    const pendingMasks: Array<{ src: string; dst: string }> = []
    const createdPlaceholders: Array<{ path: string; kind: 'file' | 'dir' }> = []
    const missingAncestors = new Set<string>()
    const visitedTargets = new Set<string>()

    const isInsideWritableRoot = (target: string, realTarget: string): string | undefined => {
      for (const w of writableRoots) {
        if (isPathWithinOrEqual(target, w, 'linux') || (realTarget !== target && isPathWithinOrEqual(realTarget, w, 'linux'))) {
          return w
        }
      }
      return undefined
    }

    const maskTarget = (target: string, depth = 0): void => {
      if (depth > 8 || visitedTargets.has(target) || !canonicalAbsolutePath(target, 'linux')) return
      visitedTargets.add(target)
      const realTarget = resolvePathAllowMissingLeafHost(target, 'linux', resolveCache)
      if (realTarget !== target) {
        // Always resolve leaf symlinks AND intermediate symlink parent directories before
        // scheduling any bwrap --ro-bind mount or placeholder creation; mounting onto a path
        // whose ancestor is a symlink causes bwrap to fail with ENOENT.
        maskTarget(realTarget, depth + 1)
        return
      }
      if (isInsidePosixDirSet(target, maskedDirSet)) {
        return
      }

      const enclosingWritable = isInsideWritableRoot(target, realTarget)
      if (!enclosingWritable && resolveCache.missing.has(target)) {
        // Already confirmed absent by resolvePathAllowMissingLeafHost and outside all writableRoots.
        return
      }

      const cachedKind = resolveCache.entryKind.get(target)
      if (cachedKind === 'dir') {
        pendingMasks.push({ src: maskDir, dst: target })
        maskedDirs.push(target)
        maskedDirSet.add(target)
        return
      }
      if (cachedKind === 'file') {
        pendingMasks.push({ src: maskFile, dst: target })
        return
      }

      let info: ReturnType<typeof lstatSync> | undefined
      try {
        info = lstatSync(target)
      } catch {
        info = undefined
      }

      if (!info) {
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
            maskedDirSet.add(target)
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
          maskedDirSet.add(topMissing)
          return
        }
        const anc = findHostMissingDenyAncestor(realTarget, writableRoots, expandedDenyPaths, maskedDirs, resolveCache)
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
        maskedDirSet.add(target)
      } else {
        pendingMasks.push({ src: maskFile, dst: target })
      }
    }

    for (const denied of expandedDenyPaths) {
      maskTarget(denied)
    }

    // Coalesce individual file masks (e.g. `.sqlite` + `-wal` + `-shm`) inside dedicated
    // plugin state subdirectories under `$DSH_HOME/*` or `$RAY_HOME/state/*` into a single
    // directory `--ro-bind` when 100% of entries in that directory are already masked files
    // and the directory does not intersect cwd, executable, or any writable root.
    let finalMasks = pendingMasks
    if (process.platform === 'linux' && pendingMasks.length >= 4) {
      const coalesceParents = new Set<string>([
        resolvePathAllowMissingLeafHost(dshHome, 'linux', resolveCache),
      ])
      if (rayHome) {
        coalesceParents.add(resolvePathAllowMissingLeafHost(posix.join(rayHome, 'state'), 'linux', resolveCache))
      }
      const resolvedExecTarget = resolvePathAllowMissingLeafHost(resolvedCommand, 'linux', resolveCache)
      const maskedFileDstSet = new Set<string>()
      const fileCountByDir = new Map<string, number>()
      for (const m of pendingMasks) {
        if (m.src !== maskFile) continue
        maskedFileDstSet.add(m.dst)
        const dir = posix.dirname(m.dst)
        if (coalesceParents.has(posix.dirname(dir))) {
          fileCountByDir.set(dir, (fileCountByDir.get(dir) ?? 0) + 1)
        }
      }
      const coalescedDirs = new Set<string>()
      const excludedDirNames = new Set(['profiles', 'lark-business', 'assistant-workspace', 'tmp', 'workspaces', 'sessions', 'work'])
      for (const [dir, count] of fileCountByDir) {
        if (count < 2 || excludedDirNames.has(posix.basename(dir))) continue
        if (
          isPathWithinOrEqual(chdirTarget, dir, 'linux')
          || isPathWithinOrEqual(resolvedExecTarget, dir, 'linux')
          || writableRoots.some(w => isPathWithinOrEqual(w, dir, 'linux') || isPathWithinOrEqual(dir, w, 'linux'))
        ) {
          continue
        }
        let entries = resolveCache.dirEntries.get(dir)
        if (entries === undefined) {
          try {
            entries = readdirSync(dir)
          } catch {
            entries = undefined
          }
        }
        if (entries !== undefined && entries.length >= 2 && entries.every(name => maskedFileDstSet.has(posix.join(dir, name)))) {
          coalescedDirs.add(dir)
        }
      }
      if (coalescedDirs.size > 0) {
        const emittedDirs = new Set<string>()
        const collapsed: Array<{ src: string; dst: string }> = []
        for (const m of pendingMasks) {
          if (m.src === maskFile) {
            const dir = posix.dirname(m.dst)
            if (coalescedDirs.has(dir)) {
              if (!emittedDirs.has(dir)) {
                emittedDirs.add(dir)
                collapsed.push({ src: maskDir, dst: dir })
              }
              continue
            }
          }
          collapsed.push(m)
        }
        finalMasks = collapsed
      }
    }

    const sortedAncestors = [...missingAncestors].sort((a, b) => a.length - b.length || (a < b ? -1 : a > b ? 1 : 0))
    for (const anc of sortedAncestors) {
      args.push('--ro-bind', anc, anc)
    }
    for (const m of finalMasks) {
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
    if (process.platform === 'darwin' && !options?.verifyExecutable) {
      ensureSandboxCacheDirs(sandboxCacheDirs)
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
      const resolvedW = resolvePathAllowMissingLeafHostStrict(w, 'darwin', resolveCache)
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
    for (const larkDir of verifiedActiveLarkDirs) {
      macWritableCandidates.push(larkDir)
    }
    const resolvedCwd = resolvePathAllowMissingLeafHost(input.cwd, 'darwin', resolveCache)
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
  const winWritablePaths = [...new Set([
    ...winRawCandidates.filter(w =>
      canonicalAbsolutePath(w, 'win32')
      && !isOverbroadHostRoot(w, homeDir, winRayHome, dshHome, 'win32')
      && !expandedDenyPaths.some(d => isPathWithinOrEqual(w, d, 'win32')),
    ),
    ...verifiedActiveLarkDirs,
  ])]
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
  const installerEntry: InstallerEntry = { resolve: resolveRayHome, options }
  const registeredSubprocessStates = new Set<WrappedSubprocessState>()
  const registeredShellStates = new Set<WrappedShellState>()
  let active = true

  const buildWrappedInput = (
    resolvers: ReadonlySet<RayHomeResolver>,
    cwd: string,
    opts: HostKernelIsolationOptions | undefined,
    env: NodeJS.ProcessEnv | undefined,
    isTerminal: boolean,
    argv: readonly string[],
    shellCommand?: string,
  ) => {
    const pathPlatform = opts?.platform ?? process.platform
    const pathApi = pathPlatform === 'win32' ? win32 : posix
    const homeDir = opts?.homeDir ?? homedir()
    const dshHome = resolveDshHomeDir(opts?.dshHome, homeDir, process.env, pathPlatform)
    const fallbackDshHome = pathApi.join(homeDir, '.dsh')
    const dshHomes = dshHome === fallbackDshHome ? [dshHome] : [dshHome, fallbackDshHome]
    const mergedEnv = mergeSubprocessEnv(process.env, env, pathPlatform)
    const prelimTainted = resolveInvocationTaintedFlag(ctx)
    const requestedLark = resolveRequestedLarkBusinessBinding({
      dshHomes,
      platform: pathPlatform,
      tainted: prelimTainted,
      argv,
      ...(shellCommand !== undefined ? { shellCommand } : {}),
      env: mergedEnv,
    })
    const resolveCache = createPathResolveCache()
    let denyPaths = resolveRayHostDenyPaths(resolvers, ctx, opts, requestedLark.dirs, resolveCache)
    let scope = resolveHostIsolationScope(ctx, resolvers, {
      cwd,
      ...(opts !== undefined ? { options: opts } : {}),
      denyPaths,
      resolveCache,
    })
    let agentSession: unknown
    if (ctx) {
      try {
        const agents = ctx.get('agents' as never) as {
          currentInitiator?: () => { session?: unknown } | undefined
        } | undefined
        agentSession = agents?.currentInitiator?.()?.session
      } catch {
        // Ignore unavailable agents service.
      }
    }
    const sandboxMode = resolveInvocationSandboxMode(ctx, agentSession)
    const isRestrictedMode = sandboxMode === 'workspace-write' || sandboxMode === 'read-only'
    let allowNetwork = !scope.tainted || !isRestrictedMode
    if (requestedLark.dirs.length > 0 && (scope.tainted || !allowNetwork || scope.tainted !== prelimTainted)) {
      denyPaths = resolveRayHostDenyPaths(resolvers, ctx, opts, undefined, resolveCache)
      scope = resolveHostIsolationScope(ctx, resolvers, {
        cwd,
        ...(opts !== undefined ? { options: opts } : {}),
        denyPaths,
        resolveCache,
      })
      allowNetwork = !scope.tainted || !isRestrictedMode
    }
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
    const effectiveLarkDirs = !scope.tainted && allowNetwork ? requestedLark.dirs : []
    const extraAllowedEnvKeys = [
      ...(opts?.extraAllowedEnvKeys ?? []),
      ...(requestedLark.envTriggered && effectiveLarkDirs.length > 0 ? LARK_BUSINESS_ALLOWED_ENV_KEYS : []),
    ]
    return {
      denyPaths,
      writableRoots: scope.writableRoots,
      ...(effectiveLarkDirs.length > 0 ? { activeLarkBusinessDirs: effectiveLarkDirs } : {}),
      ...(extraAllowedEnvKeys.length > 0 ? { extraAllowedEnvKeys } : {}),
      sandboxCacheDirs,
      allowNetwork,
      isTerminal,
      env: mergedEnv,
      resolveCache,
      ...(effectiveOptions !== undefined ? { options: effectiveOptions } : {}),
    }
  }

  const attachSubprocess = (innerCtx: Context): void => {
    if (!active) return
    const runtime = innerCtx.get('subprocess' as never, false) as SubprocessRuntimeLike | undefined
    if (!runtime || typeof runtime.spawn !== 'function') return
    const rawRuntime = unwrapCordisServiceTarget(runtime)
    if (typeof rawRuntime.spawn !== 'function') return

    let state = wrappedSubprocesses.get(rawRuntime)
      ?? ((rawRuntime as unknown as Record<symbol, unknown>)[RAY_ISOLATION_SUBPROCESS_STATE_SYM] as WrappedSubprocessState | undefined)
    if (!state) {
      if ((rawRuntime.spawn as unknown as Record<symbol, unknown>)[RAY_ISOLATION_WRAPPED_SYM] === true) {
        return
      }
      const hadOwnSpawn = Object.hasOwn(rawRuntime, 'spawn')
      const origSpawn = rawRuntime.spawn
      const hadOwnSpawnTerminal = Object.hasOwn(rawRuntime, 'spawnTerminal')
      const origSpawnTerminal = typeof rawRuntime.spawnTerminal === 'function' ? rawRuntime.spawnTerminal : undefined
      const entries = new Set<InstallerEntry>()

      const wrappedSpawn = function (this: unknown, spec: SubprocessSpawnSpecLike): SubprocessHandleLike {
        const current = state!
        const callTarget = (this ?? rawRuntime) as SubprocessRuntimeLike
        if (current.entries.size === 0) {
          return current.origSpawn.call(callTarget, spec)
        }
        // The built-in Computer Use native helper is a trusted DSH provider that needs TCC and
        // LaunchServices; the host seatbelt denies its Application Support writes and NSWorkspace
        // launch (seen as NATIVE_IO/NATIVE_STARTUP). Run exactly that helper launch unconfined.
        if (isCuaNativeHelperSpawn(spec.argv)) {
          return current.origSpawn.call(callTarget, spec)
        }
        const { resolvers, options: activeOpts } = resolveActiveIsolationConfig(current.entries)
        const prepared = buildWrappedInput(resolvers, spec.cwd, activeOpts, spec.env, false, spec.argv)
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: spec.argv,
          cwd: spec.cwd,
          ...prepared,
        })
        try {
          const handle = current.origSpawn.call(callTarget, { ...spec, argv: wrapped.argv, env: wrapped.env })
          const runCleanup = (): void => {
            try {
              wrapped.cleanup()
            } catch {
              // Best-effort mask cleanup.
            }
          }
          if (handle?.done && typeof handle.done.then === 'function') {
            void handle.done.then(runCleanup, runCleanup)
          } else {
            runCleanup()
          }
          return handle
        } catch (error) {
          wrapped.cleanup()
          throw error
        }
      }
      Object.defineProperty(wrappedSpawn, RAY_ISOLATION_WRAPPED_SYM, { value: true, configurable: true })

      let wrappedSpawnTerminal: SubprocessRuntimeLike['spawnTerminal'] | undefined
      if (origSpawnTerminal !== undefined) {
        wrappedSpawnTerminal = async function (this: unknown, spec: SubprocessTerminalSpecLike): Promise<SubprocessHandleLike> {
          const current = state!
          const callTarget = (this ?? rawRuntime) as SubprocessRuntimeLike
          if (current.entries.size === 0) {
            return await origSpawnTerminal.call(callTarget, spec)
          }
          const { resolvers, options: activeOpts } = resolveActiveIsolationConfig(current.entries)
          const prepared = buildWrappedInput(resolvers, spec.cwd, activeOpts, spec.env, true, spec.argv)
          const wrapped = wrapHostArgvWithOsIsolation({
            argv: spec.argv,
            cwd: spec.cwd,
            ...prepared,
          })
          try {
            const handle = await origSpawnTerminal.call(callTarget, { ...spec, argv: wrapped.argv, env: wrapped.env })
            const runCleanup = (): void => {
              try {
                wrapped.cleanup()
              } catch {
                // Best-effort mask cleanup.
              }
            }
            if (handle?.done && typeof handle.done.then === 'function') {
              void handle.done.then(runCleanup, runCleanup)
            } else {
              runCleanup()
            }
            return handle
          } catch (error) {
            wrapped.cleanup()
            throw error
          }
        }
        Object.defineProperty(wrappedSpawnTerminal, RAY_ISOLATION_WRAPPED_SYM, { value: true, configurable: true })
      }

      state = {
        rawTarget: rawRuntime,
        entries,
        hadOwnSpawn,
        origSpawn,
        wrappedSpawn,
        hadOwnSpawnTerminal,
        origSpawnTerminal,
        wrappedSpawnTerminal,
      }
      wrappedSubprocesses.set(rawRuntime, state)
      Object.defineProperty(rawRuntime, RAY_ISOLATION_SUBPROCESS_STATE_SYM, {
        value: state,
        configurable: true,
        writable: true,
        enumerable: false,
      })
      rawRuntime.spawn = wrappedSpawn
      if (wrappedSpawnTerminal !== undefined) {
        rawRuntime.spawnTerminal = wrappedSpawnTerminal
      }
    }
    if (!state.entries.has(installerEntry)) {
      state.entries.add(installerEntry)
      registeredSubprocessStates.add(state)
    }
  }

  const attachShell = (innerCtx: Context): void => {
    if (!active) return
    const shell = innerCtx.get('shell' as never, false) as ShellExecutorLike | undefined
    if (!shell || typeof shell.execute !== 'function') return
    const rawShell = unwrapCordisServiceTarget(shell)
    if (typeof rawShell.execute !== 'function') return

    let state = wrappedShells.get(rawShell)
      ?? ((rawShell as unknown as Record<symbol, unknown>)[RAY_ISOLATION_SHELL_STATE_SYM] as WrappedShellState | undefined)
    if (!state) {
      if ((rawShell.execute as unknown as Record<symbol, unknown>)[RAY_ISOLATION_WRAPPED_SYM] === true) {
        return
      }
      const hadOwnExecute = Object.hasOwn(rawShell, 'execute')
      const origExecute = rawShell.execute
      const entries = new Set<InstallerEntry>()

      const wrappedExecute = async function (this: unknown, spec: ShellExecSpecLike): Promise<unknown> {
        const current = state!
        const callTarget = (this ?? rawShell) as ShellExecutorLike
        // When ctx.subprocess is present or all isolation installers are disposed, pass through.
        if (current.entries.size === 0 || innerCtx.get('subprocess' as never, false)) {
          return await current.origExecute.call(callTarget, spec)
        }
        const { resolvers, options: activeOpts } = resolveActiveIsolationConfig(current.entries)
        const shellArgv = ['/bin/sh', '-c', spec.command]
        const prepared = buildWrappedInput(resolvers, spec.workdir, activeOpts, undefined, false, shellArgv, spec.command)
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: shellArgv,
          cwd: spec.workdir,
          ...prepared,
        })
        const wrappedCmd = wrapped.argv.map(shellSingleQuote).join(' ')
        try {
          const handle = await current.origExecute.call(callTarget, { ...spec, command: wrappedCmd })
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
      Object.defineProperty(wrappedExecute, RAY_ISOLATION_WRAPPED_SYM, { value: true, configurable: true })

      state = {
        rawTarget: rawShell,
        entries,
        hadOwnExecute,
        origExecute,
        wrappedExecute,
      }
      wrappedShells.set(rawShell, state)
      Object.defineProperty(rawShell, RAY_ISOLATION_SHELL_STATE_SYM, {
        value: state,
        configurable: true,
        writable: true,
        enumerable: false,
      })
      rawShell.execute = wrappedExecute
    }
    if (!state.entries.has(installerEntry)) {
      state.entries.add(installerEntry)
      registeredShellStates.add(state)
    }
  }

  attachSubprocess(ctx)
  attachShell(ctx)
  const injectSubHandle = ctx.inject(['subprocess' as never], attachSubprocess) as unknown as { dispose?: () => void } | undefined
  const injectShellHandle = ctx.inject(['shell' as never], attachShell) as unknown as { dispose?: () => void } | undefined

  const dispose = (): void => {
    if (!active) return
    active = false
    try { injectSubHandle?.dispose?.() } catch { /* ignore */ }
    try { injectShellHandle?.dispose?.() } catch { /* ignore */ }

    for (const state of registeredSubprocessStates) {
      state.entries.delete(installerEntry)
      if (state.entries.size === 0) {
        const raw = state.rawTarget as Partial<SubprocessRuntimeLike> & Record<symbol, unknown>
        if (raw.spawn === state.wrappedSpawn) {
          if (state.hadOwnSpawn) raw.spawn = state.origSpawn
          else delete raw.spawn
        }
        if (state.wrappedSpawnTerminal !== undefined && raw.spawnTerminal === state.wrappedSpawnTerminal) {
          if (state.hadOwnSpawnTerminal && state.origSpawnTerminal !== undefined) raw.spawnTerminal = state.origSpawnTerminal
          else delete raw.spawnTerminal
        }
        wrappedSubprocesses.delete(state.rawTarget)
        delete raw[RAY_ISOLATION_SUBPROCESS_STATE_SYM]
      }
    }
    registeredSubprocessStates.clear()

    for (const state of registeredShellStates) {
      state.entries.delete(installerEntry)
      if (state.entries.size === 0) {
        const raw = state.rawTarget as Partial<ShellExecutorLike> & Record<symbol, unknown>
        if (raw.execute === state.wrappedExecute) {
          if (state.hadOwnExecute) raw.execute = state.origExecute
          else delete raw.execute
        }
        wrappedShells.delete(state.rawTarget)
        delete raw[RAY_ISOLATION_SHELL_STATE_SYM]
      }
    }
    registeredShellStates.clear()
  }
  ctx.effect(() => dispose, 'assistant-isolation.host-kernel-isolation')
  return dispose
}
