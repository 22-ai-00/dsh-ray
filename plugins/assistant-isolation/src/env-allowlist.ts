import { chmodSync, existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { dirname, join, posix, win32 } from 'node:path'

export interface SandboxCacheDirs {
  readonly baseRoot: string
  readonly tmpDir: string
  readonly cacheRoot: string
  readonly npmCache: string
  readonly npmUserConfig: string
  readonly pnpmHome: string
  readonly pnpmStore: string
  readonly pnpmCache: string
  readonly pnpmState: string
  readonly pipCache: string
  readonly uvCache: string
  readonly xdgCache: string
  readonly xdgConfig: string
  readonly xdgData: string
  readonly xdgState: string
}

export function resolveSandboxCacheDirs(
  baseHome: string,
  platform: NodeJS.Platform = process.platform,
): SandboxCacheDirs {
  const pathApi = platform === 'win32' ? win32 : posix
  const tmpBase = pathApi.join(baseHome, 'tmp')
  const tmpDir = pathApi.join(tmpBase, 'sandbox-tmp')
  const cacheRoot = pathApi.join(tmpBase, 'sandbox-cache')
  return {
    baseRoot: tmpBase,
    tmpDir,
    cacheRoot,
    npmCache: pathApi.join(cacheRoot, 'npm'),
    npmUserConfig: pathApi.join(cacheRoot, 'npmrc'),
    pnpmHome: pathApi.join(cacheRoot, 'pnpm-home'),
    pnpmStore: pathApi.join(cacheRoot, 'pnpm-store'),
    pnpmCache: pathApi.join(cacheRoot, 'pnpm-cache'),
    pnpmState: pathApi.join(cacheRoot, 'pnpm-state'),
    pipCache: pathApi.join(cacheRoot, 'pip'),
    uvCache: pathApi.join(cacheRoot, 'uv'),
    xdgCache: pathApi.join(cacheRoot, 'xdg-cache'),
    xdgConfig: pathApi.join(cacheRoot, 'xdg-config'),
    xdgData: pathApi.join(cacheRoot, 'xdg-data'),
    xdgState: pathApi.join(cacheRoot, 'xdg-state'),
  }
}

export function ensureSandboxCacheDirs(dirs: SandboxCacheDirs): void {
  for (const dir of [
    dirs.baseRoot,
    dirs.tmpDir,
    dirs.cacheRoot,
    dirs.npmCache,
    dirs.pnpmHome,
    dirs.pnpmStore,
    dirs.pnpmCache,
    dirs.pnpmState,
    dirs.pipCache,
    dirs.uvCache,
    dirs.xdgCache,
    dirs.xdgConfig,
    dirs.xdgData,
    dirs.xdgState,
  ]) {
    mkdirSync(dir, { recursive: true, mode: 0o700 })
    try { chmodSync(dir, 0o700) } catch {}
  }
  if (!existsSync(dirs.npmUserConfig)) {
    try {
      writeFileSync(dirs.npmUserConfig, '', { mode: 0o600, flag: 'wx' })
    } catch {
      // Ignore concurrent creation.
    }
  }
}

const ALWAYS_FORBIDDEN_ENV_KEYS = new Set([
  'NODE_OPTIONS',
  'NODE_PATH',
  'BASH_ENV',
  'ENV',
  'IFS',
  'GIT_SSH_COMMAND',
  'GIT_EXEC_PATH',
  'PSMODULEPATH',
])

const SECRET_ENV_NAME_RE = /(?:KEY|SECRET|TOKEN|PASSWORD|CREDENTIAL|AUTH|COOKIE|PRIVATE)/i

const BASE_ALLOWLIST_KEYS = new Set([
  'LANG',
  'LC_ALL',
  'LC_CTYPE',
  'LC_MESSAGES',
  'TZ',
  'USER',
  'LOGNAME',
  'SHELL',
  'CI',
  'NO_COLOR',
  'FORCE_COLOR',
  'NODE_ENV',
  'DEBUG',
])

const NETWORK_ALLOWLIST_KEYS = new Set([
  'SSL_CERT_FILE',
  'SSL_CERT_DIR',
  'NODE_EXTRA_CA_CERTS',
  'REQUESTS_CA_BUNDLE',
  'CURL_CA_BUNDLE',
  'HTTP_PROXY',
  'HTTPS_PROXY',
  'NO_PROXY',
  'ALL_PROXY',
  'FTP_PROXY',
])

const TERMINAL_ALLOWLIST_KEYS = new Set([
  'TERM',
  'COLORTERM',
  'TERM_PROGRAM',
  'COLUMNS',
  'LINES',
])

const HOST_RUNTIME_XDG_KEYS = new Set([
  'XDG_CONFIG_HOME',
  'XDG_DATA_HOME',
  'XDG_STATE_HOME',
])

const WINDOWS_HOST_ALLOWLIST_KEYS = [
  'ProgramData',
  'ALLUSERSPROFILE',
  'ProgramFiles',
  'ProgramFiles(x86)',
  'ProgramW6432',
  'CommonProgramFiles',
  'CommonProgramFiles(x86)',
  'CommonProgramW6432',
  'HOMEDRIVE',
  'HOMEPATH',
  'COMPUTERNAME',
  'USERNAME',
  'OS',
  'PROCESSOR_ARCHITECTURE',
  'NUMBER_OF_PROCESSORS',
] as const

const WINDOWS_HOST_ALLOWLIST_UPPER = new Map(
  WINDOWS_HOST_ALLOWLIST_KEYS.map(key => [key.toUpperCase(), key]),
)

function hasAsciiControlChar(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i)
    if (code <= 0x1f || code === 0x7f) return true
  }
  return false
}

export function isForbiddenSandboxEnvKey(key: string): boolean {
  const upper = key.toUpperCase()
  if (ALWAYS_FORBIDDEN_ENV_KEYS.has(upper)) return true
  if (upper.startsWith('LD_') || upper.startsWith('DYLD_') || upper.startsWith('DSH_') || upper.startsWith('GIT_')) return true
  if (SECRET_ENV_NAME_RE.test(key)) return true
  return false
}

export interface BuildSandboxEnvAllowlistInput {
  readonly env?: Readonly<Record<string, string | undefined>>
  readonly platform?: NodeJS.Platform
  readonly homeDir: string
  readonly tmpDir: string
  readonly pathMode?: 'host-runtime' | 'locked-minimal'
  readonly extraPathEntries?: readonly string[]
  readonly allowNetwork?: boolean
  readonly isTerminal?: boolean
  readonly sandboxCacheDirs?: SandboxCacheDirs
  readonly systemRoot?: string
  readonly extraAllowedEnvKeys?: readonly string[]
}

export function buildSandboxEnvAllowlist(
  input: BuildSandboxEnvAllowlistInput,
): Record<string, string> {
  const platform = input.platform ?? process.platform
  const allowNetwork = input.allowNetwork === true
  const isTerminal = input.isTerminal === true
  const sourceEnv = input.env ?? {}
  const extraAllowedUpper = new Set(
    (input.extraAllowedEnvKeys ?? [])
      .filter(k => !isForbiddenSandboxEnvKey(k) && (allowNetwork || !NETWORK_ALLOWLIST_KEYS.has(k.toUpperCase())))
      .map(k => k.toUpperCase()),
  )

  const readEnvString = (targetUpper: string): string | undefined => {
    for (const [k, v] of Object.entries(sourceEnv)) {
      if (k.toUpperCase() !== targetUpper) continue
      if (typeof v === 'string' && v.length > 0 && !v.includes('\0')) return v
    }
    return undefined
  }

  const out: Record<string, string> = {}

  if (platform === 'win32') {
    const systemRoot = input.systemRoot ?? 'C:\\Windows'
    out['SystemRoot'] = systemRoot
    out['WINDIR'] = systemRoot
    out['COMSPEC'] = win32.join(systemRoot, 'System32', 'cmd.exe')
    out['PATHEXT'] = '.COM;.EXE;.BAT;.CMD'
    out['PATH'] = `${win32.join(systemRoot, 'System32')};${systemRoot};${win32.join(systemRoot, 'System32', 'WindowsPowerShell', 'v1.0')}`
    out['TEMP'] = input.tmpDir
    out['TMP'] = input.tmpDir
    out['USERPROFILE'] = input.homeDir
    out['HOME'] = input.homeDir
    out['LANG'] = readEnvString('LANG') ?? 'C'
    out['LC_ALL'] = readEnvString('LC_ALL') ?? 'C'

    for (const [k, v] of Object.entries(sourceEnv)) {
      if (k.length === 0 || k.includes('=') || k.includes('\0')) continue
      if (typeof v !== 'string' || v.includes('\0')) continue
      if (isForbiddenSandboxEnvKey(k)) continue
      const upper = k.toUpperCase()
      if (['SYSTEMROOT', 'WINDIR', 'COMSPEC', 'PATHEXT', 'PATH', 'TEMP', 'TMP', 'USERPROFILE', 'HOME'].includes(upper)) {
        continue
      }
      const canonicalWin = WINDOWS_HOST_ALLOWLIST_UPPER.get(upper)
      if (canonicalWin) {
        out[canonicalWin] = v
        continue
      }
      if (BASE_ALLOWLIST_KEYS.has(upper)) {
        out[upper] = v
        continue
      }
      if (NETWORK_ALLOWLIST_KEYS.has(upper)) {
        if (allowNetwork) {
          out[upper] = v
        }
        continue
      }
      if (extraAllowedUpper.has(upper)) {
        out[k] = v
      }
    }
  } else {
    let resolvedPath: string
    if (input.pathMode === 'host-runtime') {
      const pathParts: string[] = []
      const execBinDir = dirname(process.execPath)
      if (execBinDir && !execBinDir.includes('\0')) pathParts.push(execBinDir)
      for (const extra of input.extraPathEntries ?? []) {
        if (extra && !extra.includes('\0') && !pathParts.includes(extra)) pathParts.push(extra)
      }
      const callerPath = readEnvString('PATH')
      if (callerPath) {
        for (const seg of callerPath.split(':')) {
          if (seg && seg.startsWith('/') && !seg.includes('\0') && !pathParts.includes(seg)) {
            pathParts.push(seg)
          }
        }
      }
      for (const sysBin of ['/usr/local/bin', '/usr/bin', '/bin']) {
        if (!pathParts.includes(sysBin)) pathParts.push(sysBin)
      }
      resolvedPath = pathParts.join(':')
    } else {
      const defaultPathParts = ['/usr/local/bin', '/usr/bin', '/bin']
      if (platform === 'darwin') {
        defaultPathParts.shift()
        for (const extra of input.extraPathEntries ?? []) {
          if (extra.endsWith('/bin') && !defaultPathParts.includes(extra)) {
            defaultPathParts.unshift(extra)
          }
        }
      }
      resolvedPath = defaultPathParts.join(':')
    }

    out['PATH'] = resolvedPath
    out['LANG'] = readEnvString('LANG') ?? 'C'
    out['LC_ALL'] = readEnvString('LC_ALL') ?? 'C'
    out['HOME'] = input.homeDir
    out['TMPDIR'] = input.tmpDir
    if (input.pathMode === 'host-runtime') {
      out['TEMP'] = input.tmpDir
      out['TMP'] = input.tmpDir
      if (!readEnvString('SHELL')) out['SHELL'] = '/bin/sh'
    }

    for (const [k, v] of Object.entries(sourceEnv)) {
      if (k.length === 0 || k.includes('=') || k.includes('\0')) continue
      if (typeof v !== 'string' || v.includes('\0')) continue
      if (isForbiddenSandboxEnvKey(k)) continue
      const upper = k.toUpperCase()
      if (upper === 'PATH' || upper === 'HOME' || upper === 'TMPDIR' || upper === 'TEMP' || upper === 'TMP') {
        continue
      }
      if (BASE_ALLOWLIST_KEYS.has(upper)) {
        out[upper] = v
        continue
      }
      if (NETWORK_ALLOWLIST_KEYS.has(upper)) {
        if (allowNetwork) {
          out[k] = v
        }
        continue
      }
      if (isTerminal && TERMINAL_ALLOWLIST_KEYS.has(upper) && !hasAsciiControlChar(v)) {
        out[upper] = v
        continue
      }
      if (input.pathMode === 'host-runtime' && HOST_RUNTIME_XDG_KEYS.has(upper) && !hasAsciiControlChar(v)) {
        out[upper] = v
        continue
      }
      if (extraAllowedUpper.has(upper)) {
        out[k] = v
      }
    }
  }

  if (input.sandboxCacheDirs) {
    const c = input.sandboxCacheDirs
    out['TMPDIR'] = c.tmpDir
    out['TEMP'] = c.tmpDir
    out['TMP'] = c.tmpDir
    out['npm_config_cache'] = c.npmCache
    out['npm_config_store_dir'] = c.npmCache
    out['npm_config_userconfig'] = c.npmUserConfig
    out['PNPM_HOME'] = c.pnpmHome
    out['pnpm_config_store_dir'] = c.pnpmStore
    out['pnpm_config_cache_dir'] = c.pnpmCache
    out['pnpm_config_state_dir'] = c.pnpmState
    out['COREPACK_HOME'] = join(c.cacheRoot, 'corepack')
    out['PIP_CACHE_DIR'] = c.pipCache
    out['UV_CACHE_DIR'] = c.uvCache
    if (!extraAllowedUpper.has('XDG_CACHE_HOME') || out['XDG_CACHE_HOME'] === undefined) {
      out['XDG_CACHE_HOME'] = c.xdgCache
    }
    if (input.pathMode !== 'host-runtime') {
      if (!extraAllowedUpper.has('XDG_CONFIG_HOME') || out['XDG_CONFIG_HOME'] === undefined) {
        out['XDG_CONFIG_HOME'] = c.xdgConfig
      }
      if (!extraAllowedUpper.has('XDG_DATA_HOME') || out['XDG_DATA_HOME'] === undefined) {
        out['XDG_DATA_HOME'] = c.xdgData
      }
      if (!extraAllowedUpper.has('XDG_STATE_HOME') || out['XDG_STATE_HOME'] === undefined) {
        out['XDG_STATE_HOME'] = c.xdgState
      }
    }
  }

  return out
}
