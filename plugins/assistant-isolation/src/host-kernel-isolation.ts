import { getRayProtectedPaths } from '@dsh-ray/assistant-growth-contract'
import type { Context } from '@deepseek-ai/cordis'
import { accessSync, chmodSync, constants, existsSync, lstatSync, mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { join, posix, win32 } from 'node:path'
import { canonicalAbsolutePath, isPathWithinOrEqual } from './fs-ownership.js'
import { buildMacosSeatbeltCommandProfile, DEFAULT_MACOS_SANDBOX_EXEC } from './macos-command.js'
import { resolveIsolationBackend, type IsolationBackendConfig } from './platform.js'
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

function defaultVerifyExec(path: string, platform: NodeJS.Platform): boolean {
  try {
    accessSync(path, platform === 'win32' ? constants.F_OK : constants.X_OK)
    return true
  } catch {
    return false
  }
}

function resolvePathAllowMissingLeafHost(target: string, platform: NodeJS.Platform): string {
  if (platform !== process.platform || platform === 'win32') return target
  try {
    return realpathSync(target)
  } catch {
    let cur = target
    const tail: string[] = []
    while (cur !== '/' && cur !== '.' && !existsSync(cur)) {
      const parent = posix.dirname(cur)
      if (parent === cur) break
      tail.unshift(posix.basename(cur))
      cur = parent
    }
    try {
      const base = realpathSync(cur)
      return tail.length > 0 ? posix.join(base, ...tail) : base
    } catch {
      return target
    }
  }
}

export function resolveRayHostDenyPaths(resolvers: ReadonlySet<RayHomeResolver>): string[] {
  const out = new Set<string>()
  for (const resolver of resolvers) {
    const rayHome = resolver()
    if (!rayHome || typeof rayHome !== 'string') continue
    for (const protectedPath of getRayProtectedPaths(rayHome)) {
      out.add(protectedPath)
    }
  }
  return [...out].sort((a, b) => a.length - b.length || a.localeCompare(b))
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
    if (p.endsWith('.sqlite')) {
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

function shellSingleQuote(value: string): string {
  return `'${value.replace(/'/gu, "'\"'\"'")}'`
}

export function wrapHostArgvWithOsIsolation(input: {
  argv: readonly string[]
  cwd: string
  denyPaths: readonly string[]
  isTerminal?: boolean
  options?: HostKernelIsolationOptions
}): { argv: readonly string[]; cleanup: () => void } {
  if (input.denyPaths.length === 0) {
    return { argv: input.argv, cleanup: () => {} }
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
  const effectiveDenyPaths = expandedDenyPaths.length > 0 ? expandedDenyPaths : input.denyPaths
  assertNoHostDenyConflict(input.cwd, resolvedCommand, effectiveDenyPaths, pathPlatform)

  if (backend === 'linux-native') {
    const bwrap = options?.bwrapPath ?? DEFAULT_BWRAP_PATH
    const verify = options?.verifyExecutable ?? (p => defaultVerifyExec(p, 'linux'))
    if (!canonicalAbsolutePath(bwrap, 'linux') || !verify(bwrap)) {
      throw new Error(`assistant-isolation: bwrap unavailable for host kernel isolation (${bwrap})`)
    }
    const maskRoot = mkdtempSync(join(tmpdir(), 'ray-host-mask-'))
    chmodSync(maskRoot, 0o700)
    const maskDir = join(maskRoot, 'd')
    const maskFile = join(maskRoot, 'f')
    mkdirSync(maskDir, { mode: 0o555 })
    chmodSync(maskDir, 0o555)
    writeFileSync(maskFile, '', { mode: 0o000 })
    chmodSync(maskFile, 0o000)

    const args: string[] = [
      '--unshare-user-try',
      '--unshare-pid',
      '--die-with-parent',
      '--bind', '/', '/',
      '--proc', '/proc',
    ]
    if (!input.isTerminal) {
      args.push('--dev', '/dev')
    }
    const chdirTarget = resolvePathAllowMissingLeafHost(input.cwd, 'linux')
    const maskedDirs: string[] = []
    const writableRoots = [chdirTarget]
    const missingAncestors = new Set<string>()
    const pendingMasks: Array<{ src: string; dst: string }> = []
    for (const denied of expandedDenyPaths) {
      if (!canonicalAbsolutePath(denied, 'linux')) continue
      const realDenied = resolvePathAllowMissingLeafHost(denied, 'linux')
      if (maskedDirs.some(dir => isPathWithinOrEqual(denied, dir, 'linux') || isPathWithinOrEqual(realDenied, dir, 'linux'))) {
        continue
      }
      let info: ReturnType<typeof lstatSync> | undefined
      try {
        info = lstatSync(denied)
      } catch {
        info = undefined
      }
      if (!info) {
        const anc = findHostMissingDenyAncestor(realDenied, writableRoots, expandedDenyPaths, maskedDirs)
        if (anc) missingAncestors.add(anc)
        continue
      }
      if (info.isSymbolicLink()) continue
      if (info.isDirectory()) {
        pendingMasks.push({ src: maskDir, dst: denied })
        maskedDirs.push(denied)
      } else {
        pendingMasks.push({ src: maskFile, dst: denied })
      }
    }
    const sortedAncestors = [...missingAncestors].sort((a, b) => a.length - b.length || a.localeCompare(b))
    const mountOps: Array<{ path: string; op: 'ro' | 'rw' }> = sortedAncestors.map(anc => ({ path: anc, op: 'ro' }))
    if (sortedAncestors.some(anc => chdirTarget !== anc && isPathWithinOrEqual(chdirTarget, anc, 'linux'))) {
      mountOps.push({ path: chdirTarget, op: 'rw' })
    }
    mountOps.sort((a, b) => a.path.length - b.path.length || a.path.localeCompare(b.path))
    for (const m of mountOps) {
      args.push(m.op === 'ro' ? '--ro-bind' : '--bind', m.path, m.path)
    }
    for (const m of pendingMasks) {
      args.push('--ro-bind', m.src, m.dst)
    }
    args.push('--chdir', chdirTarget, '--', ...input.argv)
    let cleaned = false
    const cleanup = (): void => {
      if (cleaned) return
      cleaned = true
      try {
        rmSync(maskRoot, { recursive: true, force: true })
      } catch {
        // Ignore cleanup errors on temp mask root.
      }
    }
    return { argv: [bwrap, ...args], cleanup }
  }

  if (backend === 'macos-seatbelt') {
    const sandboxExec = options?.sandboxExecPath ?? DEFAULT_MACOS_SANDBOX_EXEC
    const verify = options?.verifyExecutable ?? (p => defaultVerifyExec(p, 'darwin'))
    if (!canonicalAbsolutePath(sandboxExec, 'darwin') || !verify(sandboxExec)) {
      throw new Error(`assistant-isolation: sandbox-exec unavailable for host kernel isolation (${sandboxExec})`)
    }
    const profile = buildMacosSeatbeltCommandProfile({
      workspacePath: input.cwd,
      tmpPath: input.cwd,
      denyPaths: effectiveDenyPaths,
      allowDefaultHostAccess: true,
    })
    return {
      argv: [sandboxExec, '-p', profile, ...input.argv],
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
  const spec = buildWindowsJobSpec({
    workspacePath: input.cwd,
    tmpPath: input.cwd,
    argv: input.argv,
    powershellPath,
    networkMode: 'outbound-https',
    denyPaths: effectiveDenyPaths,
    readOnlyPaths: winReadOnlyPaths,
    writablePaths: [input.cwd],
    isolationTokenMode: 'restricted-appcontainer',
    deadline: Date.now() + 300_000,
    timeoutMs: 300_000,
    maxOutputBytes: 4 * 1024 * 1024,
  })
  writeFileSync(specPath, JSON.stringify(spec), { encoding: 'utf8', mode: 0o600 })
  const invocation = buildWindowsJobRunnerInvocation(specPath, powershellPath)
  let cleaned = false
  return {
    argv: [invocation.command, ...invocation.args, '-Passthrough'],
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
        const denyPaths = resolveRayHostDenyPaths(state!.resolvers)
        if (denyPaths.length === 0) {
          return state!.origSpawn(spec)
        }
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: spec.argv,
          cwd: spec.cwd,
          denyPaths,
          ...(state!.options !== undefined ? { options: state!.options } : {}),
        })
        try {
          const handle = state!.origSpawn({ ...spec, argv: wrapped.argv })
          void handle.done.finally(() => wrapped.cleanup())
          return handle
        } catch (error) {
          wrapped.cleanup()
          throw error
        }
      }

      runtime.spawnTerminal = async (spec: SubprocessTerminalSpecLike): Promise<SubprocessHandleLike> => {
        const denyPaths = resolveRayHostDenyPaths(state!.resolvers)
        if (denyPaths.length === 0) {
          return await state!.origSpawnTerminal(spec)
        }
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: spec.argv,
          cwd: spec.cwd,
          denyPaths,
          isTerminal: true,
          ...(state!.options !== undefined ? { options: state!.options } : {}),
        })
        try {
          const handle = await state!.origSpawnTerminal({ ...spec, argv: wrapped.argv })
          void handle.done.finally(() => wrapped.cleanup())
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
        // When ctx.subprocess is present, all real shell executions go through wrapped ctx.subprocess.spawn.
        if (innerCtx.get('subprocess' as never)) {
          return await state!.origExecute(spec)
        }
        const denyPaths = resolveRayHostDenyPaths(state!.resolvers)
        if (denyPaths.length === 0) {
          return await state!.origExecute(spec)
        }
        const wrapped = wrapHostArgvWithOsIsolation({
          argv: ['/bin/sh', '-c', spec.command],
          cwd: spec.workdir,
          denyPaths,
          ...(state!.options !== undefined ? { options: state!.options } : {}),
        })
        const wrappedCmd = wrapped.argv.map(shellSingleQuote).join(' ')
        try {
          return await state!.origExecute({ ...spec, command: wrappedCmd })
        } finally {
          wrapped.cleanup()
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
