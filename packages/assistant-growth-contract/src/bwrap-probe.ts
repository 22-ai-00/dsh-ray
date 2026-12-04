import { execFile, execFileSync } from 'node:child_process'
import { accessSync, constants } from 'node:fs'
import { promisify } from 'node:util'

const execFileAsync = promisify(execFile)

export const DEFAULT_LINUX_BWRAP_PATH = '/usr/bin/bwrap'

export const LINUX_USERNS_REMEDIATION =
  'Linux unprivileged user namespaces are required for OS sandbox isolation. ' +
  'Ensure bubblewrap (/usr/bin/bwrap) is executable, unprivileged userns is enabled ' +
  '(sysctl kernel.unprivileged_userns_clone=1 / user.max_user_namespaces > 0), ' +
  'and on Ubuntu 23.10+/24.04 AppArmor permits bwrap userns (apparmor_parser / aa-status).'

export interface LinuxBwrapUsernsProbeResult {
  readonly available: boolean
  readonly bwrapPath: string
  readonly usernsSupported: boolean
  readonly version?: string
  readonly reason?: string
  readonly remediation?: string
}

const positiveProbeCache = new Map<string, LinuxBwrapUsernsProbeResult>()

export function clearLinuxBwrapUsernsProbeCacheForTests(): void {
  positiveProbeCache.clear()
}

function buildProbeArgs(): string[] {
  return [
    '--unshare-user',
    '--unshare-pid',
    '--die-with-parent',
    '--ro-bind',
    '/',
    '/',
    '--proc',
    '/proc',
    '--',
    '/bin/sh',
    '-c',
    'id -u',
  ]
}

export function probeLinuxBwrapUsernsSync(
  bwrapPath = DEFAULT_LINUX_BWRAP_PATH,
  options: { readonly noCache?: boolean; readonly timeoutMs?: number } = {},
): LinuxBwrapUsernsProbeResult {
  if (process.platform !== 'linux') {
    return {
      available: false,
      bwrapPath,
      usernsSupported: false,
      reason: 'not-linux',
    }
  }
  if (!options.noCache) {
    const cached = positiveProbeCache.get(bwrapPath)
    if (cached) return cached
  }
  try {
    accessSync(bwrapPath, constants.X_OK)
  } catch {
    return {
      available: false,
      bwrapPath,
      usernsSupported: false,
      reason: 'bwrap-not-executable',
      remediation: LINUX_USERNS_REMEDIATION,
    }
  }
  const timeout = options.timeoutMs ?? 5_000
  let version: string | undefined
  try {
    version = execFileSync(bwrapPath, ['--version'], { encoding: 'utf8', timeout }).trim()
  } catch {
    // Ignore version query failure; userns probe below decides readiness.
  }
  try {
    const out = execFileSync(bwrapPath, buildProbeArgs(), { encoding: 'utf8', timeout }).trim()
    const uid = Number.parseInt(out, 10)
    if (!Number.isSafeInteger(uid) || uid < 0) {
      return {
        available: false,
        bwrapPath,
        usernsSupported: false,
        ...(version === undefined ? {} : { version }),
        reason: `unexpected-uid-output:${out}`,
        remediation: LINUX_USERNS_REMEDIATION,
      }
    }
    const okResult: LinuxBwrapUsernsProbeResult = {
      available: true,
      bwrapPath,
      usernsSupported: true,
      ...(version === undefined ? {} : { version }),
    }
    if (!options.noCache) {
      positiveProbeCache.set(bwrapPath, okResult)
    }
    return okResult
  } catch (error) {
    const msg = error instanceof Error ? error.message : String(error)
    return {
      available: false,
      bwrapPath,
      usernsSupported: false,
      ...(version === undefined ? {} : { version }),
      reason: `userns-probe-failed:${msg}`,
      remediation: LINUX_USERNS_REMEDIATION,
    }
  }
}

export async function probeLinuxBwrapUserns(
  bwrapPath = DEFAULT_LINUX_BWRAP_PATH,
  options: { readonly noCache?: boolean; readonly timeoutMs?: number } = {},
): Promise<LinuxBwrapUsernsProbeResult> {
  if (process.platform !== 'linux') {
    return {
      available: false,
      bwrapPath,
      usernsSupported: false,
      reason: 'not-linux',
    }
  }
  if (!options.noCache) {
    const cached = positiveProbeCache.get(bwrapPath)
    if (cached) return cached
  }
  try {
    accessSync(bwrapPath, constants.X_OK)
  } catch {
    return {
      available: false,
      bwrapPath,
      usernsSupported: false,
      reason: 'bwrap-not-executable',
      remediation: LINUX_USERNS_REMEDIATION,
    }
  }
  const timeout = options.timeoutMs ?? 5_000
  let version: string | undefined
  try {
    const res = await execFileAsync(bwrapPath, ['--version'], { encoding: 'utf8', timeout })
    version = res.stdout.trim()
  } catch {
    // Ignore version query failure; userns probe below decides readiness.
  }
  try {
    const res = await execFileAsync(bwrapPath, buildProbeArgs(), { encoding: 'utf8', timeout })
    const out = res.stdout.trim()
    const uid = Number.parseInt(out, 10)
    if (!Number.isSafeInteger(uid) || uid < 0) {
      return {
        available: false,
        bwrapPath,
        usernsSupported: false,
        ...(version === undefined ? {} : { version }),
        reason: `unexpected-uid-output:${out}`,
        remediation: LINUX_USERNS_REMEDIATION,
      }
    }
    const okResult: LinuxBwrapUsernsProbeResult = {
      available: true,
      bwrapPath,
      usernsSupported: true,
      ...(version === undefined ? {} : { version }),
    }
    if (!options.noCache) {
      positiveProbeCache.set(bwrapPath, okResult)
    }
    return okResult
  } catch (error) {
    const msg = error instanceof Error ? error.message : String(error)
    return {
      available: false,
      bwrapPath,
      usernsSupported: false,
      ...(version === undefined ? {} : { version }),
      reason: `userns-probe-failed:${msg}`,
      remediation: LINUX_USERNS_REMEDIATION,
    }
  }
}
