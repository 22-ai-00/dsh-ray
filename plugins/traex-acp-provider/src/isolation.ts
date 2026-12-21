import {
  isForbiddenSandboxEnvKey,
  resolveSandboxCacheDirs,
  resolveUnifiedDenyPaths,
  wrapHostArgvWithOsIsolation,
  type IsolationSandboxMode,
  type TurnIsolationScope,
  type TurnIsolationScopeProvider,
} from '@dsh-ray/assistant-isolation'
import { accessSync, constants, lstatSync } from 'node:fs'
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
const AGY_NONEXISTENT_DBUS_SESSION_BUS_ADDRESS = 'unix:path=/proc/nonexistent'

function isRegularFile(candidate: string): boolean {
  try {
    return lstatSync(candidate).isFile()
  } catch {
    return false
  }
}

function pathExists(candidate: string): boolean {
  try {
    lstatSync(candidate)
    return true
  } catch {
    return false
  }
}

/**
 * Antigravity CLI (`agy` >= 1.5.31) uses `slottedTokenStorage` with two unified-session flag paths:
 * - `~/.gemini/antigravity-unified-session` when keyring is not bypassed at login time (e.g., Linux
 *   hosts with `/run/user/<uid>/bus` falling back to file storage, or login via
 *   `DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent agy login --no-browser`).
 * - `~/.gemini/antigravity-cli/antigravity-oauth-token-unified-session` when keyring is bypassed
 *   (`AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`, SSH, container, or missing D-Bus bus socket).
 *
 * Inside Linux `bwrap`, `/run/user/<uid>/bus` is masked to a `0000` regular file and host
 * `DBUS_SESSION_BUS_ADDRESS` is stripped, flipping `agy`'s `dbusDetector` to keyring-bypassed mode
 * where only the second flag path is checked. When the host already has a file-based unified token
 * paired with `~/.gemini/antigravity-unified-session` (and no `antigravity-oauth-token-unified-session`),
 * passing a synthetic, kernel-impossible `DBUS_SESSION_BUS_ADDRESS=unix:path=/proc/nonexistent`
 * keeps `agy` on the default unified flag path so it falls back immediately (`ENOENT`) to
 * `antigravity-oauth-token-unified` without forwarding host D-Bus or unmasking the user bus.
 */
function needsAgyDefaultUnifiedSessionDbusSentinel(homeDir: string): boolean {
  const geminiDir = join(homeDir, '.gemini')
  const agyDir = join(geminiDir, 'antigravity-cli')
  return (
    isRegularFile(join(agyDir, 'antigravity-oauth-token-unified'))
    && isRegularFile(join(geminiDir, 'antigravity-unified-session'))
    && !pathExists(join(agyDir, 'antigravity-oauth-token-unified-session'))
  )
}
const OFFLINE_STRIPPED_NETWORK_ENV_KEYS = new Set([
  'HTTP_PROXY',
  'HTTPS_PROXY',
  'ALL_PROXY',
  'FTP_PROXY',
  'NO_PROXY',
  'SSL_CERT_FILE',
  'SSL_CERT_DIR',
  'NODE_EXTRA_CA_CERTS',
  'REQUESTS_CA_BUNDLE',
  'CURL_CA_BUNDLE',
])

function sanitizeIsolationInputEnv(
  env: NodeJS.ProcessEnv,
  allowNetwork: boolean,
): {
  readonly scrubbedEnv: Record<string, string>
  readonly extraAllowedEnvKeys: string[]
} {
  const scrubbedEnv: Record<string, string> = {}
  const extraAllowedEnvKeys: string[] = []
  for (const [key, value] of Object.entries(env)) {
    if (typeof value !== 'string') continue
    const upper = key.toUpperCase()
    if (BLOCKED_HOST_RUNTIME_ENV_KEYS.has(upper) || isForbiddenSandboxEnvKey(key)) continue
    if (!allowNetwork && OFFLINE_STRIPPED_NETWORK_ENV_KEYS.has(upper)) continue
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
  /**
   * Optional process-level cwd (e.g. a read-only ephemeral agent directory for `agy --agent dsh-relay`)
   * passed to the OS isolation wrapper as `--chdir` / launch cwd while keeping `writableRoots`
   * scoped to `workspaceRoot` + state directories.
   */
  readonly processCwd?: string
  readonly env: NodeJS.ProcessEnv
  readonly sessionId?: string
  readonly turnIsolationScope?: TurnIsolationScope
  readonly resolveTurnIsolationScope?: TurnIsolationScopeProvider
  readonly sandboxMode?: IsolationSandboxMode
  readonly allowNetwork?: boolean
}): IsolatedAcpSpawnConfig {
  assertCommandExistsOnHost(input.command, input.env['PATH'])

  const scope = input.turnIsolationScope ?? input.resolveTurnIsolationScope?.(input.sessionId)
  const tainted = scope?.tainted === true
  const workspaceRoot = tainted && scope?.boundWorkspace ? scope.boundWorkspace : input.cwd
  const isRestrictedMode = input.sandboxMode === 'workspace-write' || input.sandboxMode === 'read-only'
  const allowNetwork = input.allowNetwork !== undefined
    ? input.allowNetwork
    : (!tainted || !isRestrictedMode)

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
  const { scrubbedEnv, extraAllowedEnvKeys } = sanitizeIsolationInputEnv(input.env, allowNetwork)
  if (
    process.platform === 'linux'
    && input.backend === 'agy'
    && needsAgyDefaultUnifiedSessionDbusSentinel(homeDir)
  ) {
    scrubbedEnv['DBUS_SESSION_BUS_ADDRESS'] = AGY_NONEXISTENT_DBUS_SESSION_BUS_ADDRESS
    extraAllowedEnvKeys.push('DBUS_SESSION_BUS_ADDRESS')
  }
  const wrapped = wrapHostArgvWithOsIsolation({
    argv: [input.command, ...input.args],
    cwd: input.processCwd ?? workspaceRoot,
    denyPaths,
    writableRoots: [workspaceRoot, ...stateWritableDirs],
    sandboxCacheDirs,
    allowNetwork,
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
