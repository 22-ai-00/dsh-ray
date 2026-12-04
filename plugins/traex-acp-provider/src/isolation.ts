import {
  isForbiddenSandboxEnvKey,
  resolveSandboxCacheDirs,
  resolveUnifiedDenyPaths,
  wrapHostArgvWithOsIsolation,
  type TurnIsolationScope,
  type TurnIsolationScopeProvider,
} from '@dsh-ray/assistant-isolation'
import { accessSync, constants } from 'node:fs'
import { homedir } from 'node:os'
import { delimiter, isAbsolute, join } from 'node:path'

export type TraexAcpBackend = 'traex' | 'agy'

export interface IsolatedAcpSpawnConfig {
  readonly command: string
  readonly args: readonly string[]
  readonly env: NodeJS.ProcessEnv
  readonly cleanup: () => void
}

function isExecutableFile(candidate: string): boolean {
  try {
    accessSync(candidate, constants.X_OK)
    return true
  } catch {
    return false
  }
}

function assertCommandExistsOnHost(command: string, pathEnv: string | undefined): void {
  if (process.platform === 'win32') return
  if (command.includes('/')) {
    if (!isExecutableFile(command)) {
      throw Object.assign(new Error(`spawn ${command} ENOENT`), { code: 'ENOENT' })
    }
    return
  }
  const dirs = (pathEnv ?? process.env['PATH'] ?? '').split(delimiter).filter(Boolean)
  for (const dir of dirs) {
    if (isExecutableFile(join(dir, command))) return
  }
  throw Object.assign(new Error(`spawn ${command} ENOENT`), { code: 'ENOENT' })
}

const BLOCKED_HOST_RUNTIME_ENV_KEYS = new Set(['DBUS_SESSION_BUS_ADDRESS', 'XDG_RUNTIME_DIR'])

function sanitizeIsolationInputEnv(env: NodeJS.ProcessEnv): {
  readonly scrubbedEnv: Record<string, string>
  readonly extraAllowedEnvKeys: string[]
} {
  const scrubbedEnv: Record<string, string> = {}
  const extraAllowedEnvKeys: string[] = []
  for (const [key, value] of Object.entries(env)) {
    if (typeof value !== 'string') continue
    if (BLOCKED_HOST_RUNTIME_ENV_KEYS.has(key.toUpperCase()) || isForbiddenSandboxEnvKey(key)) continue
    scrubbedEnv[key] = value
    extraAllowedEnvKeys.push(key)
  }
  return { scrubbedEnv, extraAllowedEnvKeys }
}

export function wrapTraexWithOsIsolation(input: {
  readonly backend: TraexAcpBackend
  readonly command: string
  readonly args: readonly string[]
  readonly cwd: string
  readonly env: NodeJS.ProcessEnv
  readonly sessionId?: string
  readonly turnIsolationScope?: TurnIsolationScope
  readonly resolveTurnIsolationScope?: TurnIsolationScopeProvider
}): IsolatedAcpSpawnConfig {
  assertCommandExistsOnHost(input.command, input.env['PATH'])

  const scope = input.turnIsolationScope ?? input.resolveTurnIsolationScope?.(input.sessionId)
  const tainted = scope?.tainted === true
  const workspaceRoot = tainted && scope?.boundWorkspace ? scope.boundWorkspace : input.cwd

  const homeDir = homedir()
  const dshHome = process.env['DSH_HOME'] && isAbsolute(process.env['DSH_HOME'])
    ? process.env['DSH_HOME']
    : join(homeDir, '.dsh')
  const rayHome = process.env['RAY_HOME'] && isAbsolute(process.env['RAY_HOME'])
    ? process.env['RAY_HOME']
    : join(homeDir, '.ray')
  const { denyPaths } = resolveUnifiedDenyPaths({
    homeDir,
    dshHome,
    rayHome,
    env: process.env,
  })

  const stateWritableDirs: string[] = []
  if (input.backend === 'traex') {
    const traeHome = input.env['TRAE_HOME']
    if (traeHome && isAbsolute(traeHome)) stateWritableDirs.push(traeHome)
    stateWritableDirs.push(
      join(homeDir, '.trae'),
      join(homeDir, '.trae-cn'),
      join(homeDir, '.trae-aicc-internal'),
      join(homeDir, '.trae-cn-server'),
    )
  } else {
    stateWritableDirs.push(join(homeDir, '.gemini', 'antigravity-cli'))
  }

  const sandboxCacheDirs = resolveSandboxCacheDirs(dshHome)
  const { scrubbedEnv, extraAllowedEnvKeys } = sanitizeIsolationInputEnv(input.env)
  const wrapped = wrapHostArgvWithOsIsolation({
    argv: [input.command, ...input.args],
    cwd: workspaceRoot,
    denyPaths,
    writableRoots: [workspaceRoot, ...stateWritableDirs],
    sandboxCacheDirs,
    allowNetwork: !tainted,
    env: scrubbedEnv,
    extraAllowedEnvKeys,
    options: {
      rayHome,
      dshHome,
      homeDir,
    },
  })

  const [command, ...args] = wrapped.argv
  if (!command) {
    wrapped.cleanup()
    throw new Error('traex-acp-provider: isolated wrapper produced empty argv')
  }
  return {
    command,
    args,
    env: wrapped.env,
    cleanup: wrapped.cleanup,
  }
}
