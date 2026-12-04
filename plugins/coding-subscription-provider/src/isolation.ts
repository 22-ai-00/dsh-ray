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
import { basename, delimiter, isAbsolute, join } from 'node:path'
import type { ProviderId } from './providers.js'

export interface IsolatedCliSpawnConfig {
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

export function detectCodingCliProvider(command: string, args: readonly string[] = []): ProviderId | undefined {
  const base = basename(command).toLowerCase()
  if (base === 'codex' || base.startsWith('codex.')) return 'codex'
  if (base === 'claude' || base.startsWith('claude.')) return 'claude'
  if (base === 'cursor-agent' || base === 'cursor' || base.startsWith('cursor-agent.')) return 'cursor'
  if (base === 'grok' || base.startsWith('grok.')) return 'grok'
  if (args[0] === 'login' && args[1] === 'status') return 'codex'
  if (args[0] === 'auth' && args[1] === 'status') return 'claude'
  return undefined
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

export function wrapCodingCliWithOsIsolation(input: {
  readonly provider?: ProviderId
  readonly command: string
  readonly args: readonly string[]
  readonly cwd: string
  readonly env: NodeJS.ProcessEnv
  readonly extraWritablePaths?: readonly string[]
  readonly sessionId?: string
  readonly turnIsolationScope?: TurnIsolationScope
  readonly resolveTurnIsolationScope?: TurnIsolationScopeProvider
}): IsolatedCliSpawnConfig {
  assertCommandExistsOnHost(input.command, input.env['PATH'])

  const scope = input.turnIsolationScope ?? input.resolveTurnIsolationScope?.(input.sessionId)
  const tainted = scope?.tainted === true
  const workspaceRoot = tainted && scope?.boundWorkspace ? scope.boundWorkspace : input.cwd
  const effectiveExtraWritable = tainted ? [] : (input.extraWritablePaths ?? [])

  const provider = input.provider ?? detectCodingCliProvider(input.command, input.args)
  const homeDir = homedir()
  const codexHome = input.env['CODEX_HOME'] && isAbsolute(input.env['CODEX_HOME'])
    ? input.env['CODEX_HOME']
    : join(homeDir, '.codex')
  const excludePaths = provider === 'codex'
    ? [join(codexHome, 'auth.json'), join(homeDir, '.codex', 'auth.json')]
    : []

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
    codexHome,
    excludePaths,
    env: process.env,
  })

  const stateWritableDirs: string[] = []
  if (provider === 'codex') {
    stateWritableDirs.push(codexHome, join(homeDir, '.codex'))
  } else if (provider === 'claude') {
    if (input.env['CLAUDE_CONFIG_DIR'] && isAbsolute(input.env['CLAUDE_CONFIG_DIR'])) {
      stateWritableDirs.push(input.env['CLAUDE_CONFIG_DIR'])
    }
    stateWritableDirs.push(join(homeDir, '.claude'))
  } else if (provider === 'cursor') {
    if (input.env['CURSOR_CONFIG_DIR'] && isAbsolute(input.env['CURSOR_CONFIG_DIR'])) {
      stateWritableDirs.push(input.env['CURSOR_CONFIG_DIR'])
    }
    stateWritableDirs.push(join(homeDir, '.cursor'), join(homeDir, '.config', 'cursor'))
  } else if (provider === 'grok') {
    for (const key of ['GROK_HOME', 'GROK_CONFIG_DIR', 'XAI_CONFIG_DIR'] as const) {
      const val = input.env[key]
      if (val && isAbsolute(val)) stateWritableDirs.push(val)
    }
    stateWritableDirs.push(join(homeDir, '.grok'), join(homeDir, '.config', 'grok'), join(homeDir, '.config', 'xai'))
  }

  const sandboxCacheDirs = resolveSandboxCacheDirs(dshHome)
  const { scrubbedEnv, extraAllowedEnvKeys } = sanitizeIsolationInputEnv(input.env)
  const wrapped = wrapHostArgvWithOsIsolation({
    argv: [input.command, ...input.args],
    cwd: workspaceRoot,
    denyPaths,
    writableRoots: [
      workspaceRoot,
      ...effectiveExtraWritable,
      ...stateWritableDirs,
    ],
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
    throw new Error('coding-subscription-provider: isolated wrapper produced empty argv')
  }
  return {
    command,
    args,
    env: wrapped.env,
    cleanup: wrapped.cleanup,
  }
}
