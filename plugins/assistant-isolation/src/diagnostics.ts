import type { ResolvedHostWritableScope } from '@dsh-ray/assistant-growth-contract'
import type { Context } from '@deepseek-ai/cordis'
import { existsSync, lstatSync, readdirSync, readFileSync, realpathSync } from 'node:fs'
import { createRequire } from 'node:module'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { resolveDshHomeDir, resolveUnifiedDenyPaths } from './deny-paths.js'
import { isForbiddenSandboxEnvKey, resolveSandboxCacheDirs, type SandboxCacheDirs } from './env-allowlist.js'
import { canonicalAbsolutePath, isPrivateDirectoryStats, matchesOwnerUid } from './fs-ownership.js'
import { resolveHostIsolationScope, type RayHomeResolver } from './host-kernel-isolation.js'
import { DEFAULT_MACOS_SANDBOX_EXEC } from './macos-command.js'
import { resolveIsolationBackend, type IsolationBackend } from './platform.js'
import { probeLinuxBwrapUsernsSync, type LinuxBwrapUsernsProbeResult } from './probe.js'
import { DEFAULT_BWRAP_PATH } from './subprocess.js'
import type { IsolationGrant } from './types.js'
import { DEFAULT_WINDOWS_POWERSHELL } from './windows-job.js'

export type IsolationGrantDiagnosticReason =
  | 'database-missing' | 'database-unavailable' | 'database-corrupt' | 'schema-unsupported'
  | 'grant-missing' | 'grant-config-mismatch' | 'grant-revoked' | 'grant-expired'
  | 'max-runs-exhausted' | 'duration-budget-exhausted'

export interface IsolationGrantDiagnostic {
  readonly status: 'available' | 'ineligible' | 'unavailable'
  readonly reasons: readonly IsolationGrantDiagnosticReason[]
  readonly runsUsed: number | null
  readonly durationReservedMs: number | null
  readonly remainingRuns: number | null
  readonly remainingDurationMs: number | null
  readonly activeJobs: number | null
  readonly unknownJobs: number | null
}

const DIGEST = /^[a-f0-9]{64}$/u
const TEXT = /^[^\p{Cc}]{1,4096}$/u
const positive = (value: unknown): value is number => Number.isSafeInteger(value) && (value as number) > 0
const timestamp = (value: unknown): value is number => Number.isSafeInteger(value) && (value as number) >= 0

function freeze<T>(value: T): T {
  if (value !== null && typeof value === 'object' && !Object.isFrozen(value)) {
    for (const item of Object.values(value as Record<string, unknown>)) freeze(item)
    Object.freeze(value)
  }
  return value
}
function unavailable(reason: Extract<IsolationGrantDiagnosticReason, 'database-missing' | 'database-unavailable' | 'database-corrupt' | 'schema-unsupported'>): IsolationGrantDiagnostic {
  return freeze({ status: 'unavailable', reasons: freeze([reason]), runsUsed: null, durationReservedMs: null,
    remainingRuns: null, remainingDurationMs: null, activeJobs: null, unknownJobs: null })
}
function validate(input: { stateRoot: string; grant: IsolationGrant; now?: number }): { stateRoot: string; grant: IsolationGrant; now: number } {
  const grantKeys = ['id', 'revision', 'principalDigest', 'principalRecordId', 'principalVersion', 'workspace', 'agentPreset', 'expiresAt', 'maxRuns', 'maxTotalDurationMs']
  if (input === null || typeof input !== 'object' || Object.getPrototypeOf(input) !== Object.prototype || Object.keys(input).some(key => key !== 'stateRoot' && key !== 'grant' && key !== 'now')
    || !canonicalAbsolutePath(input.stateRoot)
    || !input.grant || typeof input.grant !== 'object' || Object.getPrototypeOf(input.grant) !== Object.prototype || Object.keys(input.grant).length !== grantKeys.length || grantKeys.some(key => !Object.hasOwn(input.grant, key))) throw new Error('invalid isolation grant diagnostic input')
  const grant = input.grant
  if (typeof grant.id !== 'string' || !TEXT.test(grant.id) || !positive(grant.revision) || typeof grant.principalDigest !== 'string' || !DIGEST.test(grant.principalDigest) || typeof grant.principalRecordId !== 'string' || !TEXT.test(grant.principalRecordId)
    || !positive(grant.principalVersion) || !canonicalAbsolutePath(grant.workspace)
    || typeof grant.agentPreset !== 'string' || !TEXT.test(grant.agentPreset) || !positive(grant.expiresAt) || !positive(grant.maxRuns) || !positive(grant.maxTotalDurationMs)) throw new Error('invalid isolation grant diagnostic input')
  const now = input.now ?? Date.now()
  if (!timestamp(now)) throw new Error('invalid isolation grant diagnostic clock')
  return { stateRoot: input.stateRoot, grant: freeze({ ...grant }), now }
}
function safeCount(value: unknown): number | undefined { return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : undefined }

/** Read-only ledger inspection for an operator doctor. It never creates, migrates, leases, or consumes grants. */
export function inspectIsolationGrant(input: { stateRoot: string; grant: IsolationGrant; now?: number }): IsolationGrantDiagnostic {
  const { stateRoot, grant, now } = validate(input)
  const path = join(stateRoot, 'ledger.sqlite')
  if (!existsSync(path) && !existsSync(stateRoot)) return unavailable('database-missing')
  try {
    const root = lstatSync(stateRoot)
    if (realpathSync(stateRoot) !== stateRoot || !isPrivateDirectoryStats(root)) return unavailable('database-unavailable')
    const file = lstatSync(path)
    if (!file.isFile() || file.isSymbolicLink() || !matchesOwnerUid(file.uid)) return unavailable('database-unavailable')
  } catch {
    return existsSync(stateRoot) ? unavailable('database-unavailable') : unavailable('database-missing')
  }
  let database: DatabaseSync | undefined
  let transaction = false
  try {
    database = new DatabaseSync(path, { readOnly: true })
    database.exec('PRAGMA query_only=ON; PRAGMA busy_timeout=250; BEGIN;'); transaction = true
    const version = (database.prepare('PRAGMA user_version').get() as { user_version?: unknown }).user_version
    if (version !== 7 && version !== 8 && version !== 9 && version !== 10) return unavailable('schema-unsupported')
    const schema = database.prepare("SELECT value FROM schema_meta WHERE key='schema-version'").get() as { value?: unknown } | undefined
    if (schema?.value !== String(version)) return unavailable('schema-unsupported')
    const row = database.prepare('SELECT revision, expires_at, max_runs, max_total_duration_ms, revoked, principal_digest, principal_record_id, principal_version, workspace, agent_preset FROM isolation_grants WHERE id=?').get(grant.id) as Record<string, unknown> | undefined
    if (row !== undefined) {
      const positiveFields = ['revision', 'expires_at', 'max_runs', 'max_total_duration_ms', 'principal_version'] as const
      if (positiveFields.some(key => !positive(row[key])) || (row.revoked !== 0 && row.revoked !== 1) || typeof row.principal_digest !== 'string' || typeof row.principal_record_id !== 'string' || typeof row.workspace !== 'string' || typeof row.agent_preset !== 'string') return unavailable('database-corrupt')
    }
    const usage = database.prepare('SELECT COUNT(*) AS runs, COALESCE(SUM(reserved_duration_ms), 0) AS duration FROM isolation_jobs WHERE grant_id=?').get(grant.id) as { runs?: unknown; duration?: unknown }
    const active = database.prepare("SELECT COUNT(*) AS active FROM isolation_jobs WHERE grant_id=? AND (status IN ('prepared','running') OR (result_json IS NOT NULL AND json_extract(result_json, '$.quiescent')=0))").get(grant.id) as { active?: unknown }
    const unknown = database.prepare("SELECT COUNT(*) AS unknown_jobs FROM isolation_jobs WHERE grant_id=? AND (status='unknown' OR (result_json IS NOT NULL AND json_extract(result_json, '$.status')='unknown'))").get(grant.id) as { unknown_jobs?: unknown }
    const runsUsed = safeCount(usage.runs); const durationReservedMs = safeCount(usage.duration); const activeJobs = safeCount(active.active); const unknownJobs = safeCount(unknown.unknown_jobs)
    if (runsUsed === undefined || durationReservedMs === undefined || activeJobs === undefined || unknownJobs === undefined) return unavailable('database-corrupt')
    const remainingRuns = Math.max(0, grant.maxRuns - runsUsed); const remainingDurationMs = Math.max(0, grant.maxTotalDurationMs - durationReservedMs)
    const reasons: IsolationGrantDiagnosticReason[] = []
    if (row === undefined) reasons.push('grant-missing')
    else {
      const mismatch = row.revision !== grant.revision || row.expires_at !== grant.expiresAt || row.max_runs !== grant.maxRuns || row.max_total_duration_ms !== grant.maxTotalDurationMs
        || row.principal_digest !== grant.principalDigest || row.principal_record_id !== grant.principalRecordId || row.principal_version !== grant.principalVersion || row.workspace !== grant.workspace || row.agent_preset !== grant.agentPreset
      if (mismatch) reasons.push('grant-config-mismatch')
      if (row.revoked === 1) reasons.push('grant-revoked')
    }
    if (grant.expiresAt <= now) reasons.push('grant-expired')
    if (runsUsed >= grant.maxRuns) reasons.push('max-runs-exhausted')
    if (durationReservedMs >= grant.maxTotalDurationMs) reasons.push('duration-budget-exhausted')
    return freeze({ status: reasons.length === 0 ? 'available' : 'ineligible', reasons: freeze(reasons), runsUsed, durationReservedMs,
      remainingRuns, remainingDurationMs, activeJobs, unknownJobs })
  } catch (error) {
    const message = error instanceof Error ? error.message.toLowerCase() : ''
    return unavailable(message.includes('malformed') || message.includes('database disk image') || message.includes('not a database') ? 'database-corrupt' : 'database-unavailable')
  } finally {
    if (transaction) try { database?.exec('COMMIT') } catch { try { database?.exec('ROLLBACK') } catch {} }
    database?.close()
  }
}

export interface HostIsolationDiagnosticInput {
  readonly ctx?: Context
  readonly cwd?: string
  readonly rayHome?: string
  readonly dshHome?: string
  readonly homeDir?: string
  readonly bwrapPath?: string
  readonly sandboxExecPath?: string
  readonly powershellPath?: string
  readonly extraDenyPaths?: readonly string[]
  readonly extraWritableRoots?: readonly string[]
  readonly platform?: NodeJS.Platform
}

export interface McpServerCredentialFinding {
  readonly serverName: string
  readonly transport: 'stdio' | 'streamable-http' | 'unknown'
  readonly source: 'mcpManager' | 'profileConfig'
  readonly profile?: string
  readonly status: 'credential-ref' | 'literal-secret-flagged' | 'no-secret-keys'
  readonly flaggedKeys: readonly string[]
  readonly credentialRefsCount: number
}

export interface HostMcpIsolationDiagnostic {
  readonly stdioIsolation: 'scrubbed-parent-env-outside-bwrap'
  readonly note: string
  readonly profileConfigMasked: boolean
  readonly servers: readonly McpServerCredentialFinding[]
  readonly flaggedCount: number
}

export interface HostIsolationDiagnostic {
  readonly platform: NodeJS.Platform
  readonly backend: IsolationBackend
  readonly defaultOn: true
  readonly envIsolation: 'clearenv-allowlist'
  readonly usernsProbe?: LinuxBwrapUsernsProbeResult
  readonly macosSandboxExec?: { readonly path: string; readonly available: boolean }
  readonly windowsJob?: { readonly path: string; readonly available: boolean; readonly note: string }
  readonly scope: ResolvedHostWritableScope
  readonly writableRoots: readonly string[]
  readonly denyPaths: readonly string[]
  readonly readOnlyInstallPaths: readonly string[]
  readonly denySummary: {
    readonly rayHome?: string
    readonly dshHome: string
    readonly totalDenyPaths: number
    readonly extractedKeyPaths: readonly string[]
  }
  readonly sandboxCacheDirs: SandboxCacheDirs
  readonly mcpIsolation: HostMcpIsolationDiagnostic
}

const CREDENTIAL_REF_TOKEN_RE = /\$\{credential:[A-Za-z_][A-Za-z0-9_]*\}/u
const CREDENTIAL_REF_GLOBAL_RE = /\$\{credential:[A-Za-z_][A-Za-z0-9_]*\}/gu
const LITERAL_SECRET_VALUE_RE = /^(?:Bearer\s+\S+|(?:ghp|github_pat|sk|xox[baprs])[-_][A-Za-z0-9_-]{8,}|(?:AKIA|ASIA)[A-Z0-9]{16})/iu
const LITERAL_URI_USERINFO_RE = /^[a-z][a-z0-9+.-]*:\/\/[^/@\s]+:[^/@\s]+@/iu

function inspectMcpServerEntryConfig(
  serverName: string,
  rawEntry: unknown,
  source: 'mcpManager' | 'profileConfig',
  profile?: string,
): McpServerCredentialFinding {
  const entry = rawEntry !== null && typeof rawEntry === 'object' && !Array.isArray(rawEntry)
    ? rawEntry as Record<string, unknown>
    : {}
  const transport: 'stdio' | 'streamable-http' | 'unknown' =
    entry['transport'] === 'stdio' || entry['transport'] === 'streamable-http'
      ? entry['transport']
      : 'unknown'
  const flaggedKeys = new Set<string>()
  let credentialRefsCount = 0

  const inspectDict = (dict: unknown, prefix: string): void => {
    if (dict === null || typeof dict !== 'object' || Array.isArray(dict)) return
    for (const [key, value] of Object.entries(dict as Record<string, unknown>)) {
      if (typeof value !== 'string') continue
      const refs = value.match(CREDENTIAL_REF_GLOBAL_RE)
      if (refs !== null) credentialRefsCount += refs.length
      if (value.trim() === '') continue
      const hasRef = CREDENTIAL_REF_TOKEN_RE.test(value)
      if (isForbiddenSandboxEnvKey(key)) {
        if (!hasRef) flaggedKeys.add(`${prefix}.${key}`)
      } else if (!hasRef && LITERAL_SECRET_VALUE_RE.test(value.trim())) {
        flaggedKeys.add(`${prefix}.${key}`)
      }
    }
  }

  inspectDict(entry['env'], 'env')
  inspectDict(entry['headers'], 'headers')
  if (typeof entry['url'] === 'string') {
    const urlRefs = entry['url'].match(CREDENTIAL_REF_GLOBAL_RE)
    if (urlRefs !== null) credentialRefsCount += urlRefs.length
    if (!CREDENTIAL_REF_TOKEN_RE.test(entry['url']) && LITERAL_URI_USERINFO_RE.test(entry['url'].trim())) {
      flaggedKeys.add('url')
    }
  }

  const flagged = [...flaggedKeys].sort()
  const status: McpServerCredentialFinding['status'] = flagged.length > 0
    ? 'literal-secret-flagged'
    : credentialRefsCount > 0
      ? 'credential-ref'
      : 'no-secret-keys'
  return {
    serverName,
    transport,
    source,
    ...(profile === undefined ? {} : { profile }),
    status,
    flaggedKeys: flagged,
    credentialRefsCount,
  }
}

function collectProfileMcpServersFromYamlRows(
  rows: unknown,
  profile: string,
  out: McpServerCredentialFinding[],
): void {
  const list = Array.isArray(rows)
    ? rows
    : rows !== null && typeof rows === 'object' && Array.isArray((rows as { plugins?: unknown }).plugins)
      ? (rows as { plugins: unknown[] }).plugins
      : undefined
  if (list === undefined) return
  for (const row of list) {
    if (row === null || typeof row !== 'object' || Array.isArray(row)) continue
    const rec = row as Record<string, unknown>
    const cfg = rec['config']
    if (cfg === null || typeof cfg !== 'object' || Array.isArray(cfg)) continue
    const cfgRec = cfg as Record<string, unknown>
    if (
      rec['name'] === '@deepseek-ai/dsh-mcp-manager'
      || rec['id'] === 'mcp-manager'
      || (cfgRec['servers'] !== null && typeof cfgRec['servers'] === 'object' && !Array.isArray(cfgRec['servers']))
    ) {
      const servers = cfgRec['servers']
      if (servers !== null && typeof servers === 'object' && !Array.isArray(servers)) {
        for (const [serverName, entry] of Object.entries(servers as Record<string, unknown>)) {
          out.push(inspectMcpServerEntryConfig(serverName, entry, 'profileConfig', profile))
        }
      }
    } else if (rec['name'] === '@deepseek-ai/dsh-mcp-client' && typeof cfgRec['serverName'] === 'string' && cfgRec['serverName'].trim() !== '') {
      out.push(inspectMcpServerEntryConfig(cfgRec['serverName'].trim(), cfgRec, 'profileConfig', profile))
    }
  }
}

type YamlParseDocument = (source: string) => { toJSON(): unknown }

function loadYamlParseDocument(): YamlParseDocument | null {
  try {
    const req = createRequire(import.meta.url)
    const mod = req('yaml') as { parseDocument?: unknown } | undefined
    return typeof mod?.parseDocument === 'function'
      ? (mod.parseDocument as YamlParseDocument)
      : null
  } catch {
    return null
  }
}

function inspectMcpIsolationDiagnostics(
  ctx: Context | undefined,
  dshHome: string,
  platform: NodeJS.Platform,
): HostMcpIsolationDiagnostic {
  const findings: McpServerCredentialFinding[] = []
  const seenManagerServers = new Set<string>()
  let yamlParserUnavailable = false

  if (ctx !== undefined) {
    try {
      const mcpManager = ctx.get('mcpManager' as never) as {
        list?: () => readonly { name?: string }[]
        config?: { servers?: { get?: () => Readonly<Record<string, unknown>> } }
      } | undefined
      const configured = mcpManager?.config?.servers?.get?.()
      if (configured !== null && configured !== undefined && typeof configured === 'object') {
        for (const [serverName, entry] of Object.entries(configured)) {
          seenManagerServers.add(serverName)
          findings.push(inspectMcpServerEntryConfig(serverName, entry, 'mcpManager'))
        }
      }
      const listed = mcpManager?.list?.()
      if (Array.isArray(listed)) {
        for (const item of listed) {
          if (typeof item?.name === 'string' && item.name !== '' && !seenManagerServers.has(item.name)) {
            seenManagerServers.add(item.name)
            findings.push(inspectMcpServerEntryConfig(item.name, {}, 'mcpManager'))
          }
        }
      }
    } catch {
      // Ignore unavailable mcpManager service.
    }
  }

  if (platform === process.platform) {
    const profilesDir = join(dshHome, 'profiles')
    let cachedYamlParseDocument: YamlParseDocument | null | undefined
    try {
      for (const entry of readdirSync(profilesDir, { withFileTypes: true })) {
        if (entry.name.startsWith('.')) continue
        const profileDir = join(profilesDir, entry.name)
        let isDir = entry.isDirectory()
        if (entry.isSymbolicLink()) {
          try {
            isDir = lstatSync(realpathSync(profileDir)).isDirectory()
          } catch {
            isDir = false
          }
        }
        if (!isDir) continue
        for (const yamlName of ['cordis.yml', 'cordis.patch.yml']) {
          const yamlPath = join(profileDir, yamlName)
          if (!existsSync(yamlPath)) continue
          if (cachedYamlParseDocument === undefined) {
            cachedYamlParseDocument = loadYamlParseDocument()
          }
          if (cachedYamlParseDocument === null) {
            yamlParserUnavailable = true
            continue
          }
          try {
            const parsed = cachedYamlParseDocument(readFileSync(yamlPath, 'utf8')).toJSON() as unknown
            collectProfileMcpServersFromYamlRows(parsed, entry.name, findings)
          } catch {
            // Ignore malformed YAML without printing raw contents.
          }
        }
        const settingsPath = join(profileDir, 'settings.json')
        if (existsSync(settingsPath)) {
          try {
            const parsed = JSON.parse(readFileSync(settingsPath, 'utf8')) as {
              mcp?: { servers?: Record<string, unknown> }
              servers?: Record<string, unknown>
            }
            const servers = parsed?.mcp?.servers ?? parsed?.servers
            if (servers !== null && servers !== undefined && typeof servers === 'object' && !Array.isArray(servers)) {
              for (const [serverName, srv] of Object.entries(servers)) {
                findings.push(inspectMcpServerEntryConfig(serverName, srv, 'profileConfig', entry.name))
              }
            }
          } catch {
            // Ignore malformed settings.json.
          }
        }
      }
    } catch {
      // $DSH_HOME/profiles may not exist yet.
    }
  }

  const baseNote = 'Host dsh-mcp-client spawns stdio servers via @modelcontextprotocol/client/stdio with scrubbedParentEnv() + per-server env outside ctx.subprocess (not bwrap/seatbelt confined); bash remains confined via --clearenv and $DSH_HOME/profiles/* config masking.'
  const note = yamlParserUnavailable
    ? `${baseNote} Profile YAML MCP config inspection skipped because the "yaml" package is unavailable.`
    : baseNote

  return {
    stdioIsolation: 'scrubbed-parent-env-outside-bwrap',
    note,
    profileConfigMasked: platform !== 'win32',
    servers: findings,
    flaggedCount: findings.filter(f => f.status === 'literal-secret-flagged').length,
  }
}

/**
 * Inspect active host OS isolation configuration, backend readiness, writable roots, and unified deny mask.
 * Used by `doctor` commands (`packages/cli` and `plugins/owner-console`).
 */
export function inspectHostIsolationDiagnostics(
  input: HostIsolationDiagnosticInput = {},
): HostIsolationDiagnostic {
  const platform = input.platform ?? process.platform
  const backend = resolveIsolationBackend('auto', platform)
  const homeDir = input.homeDir ?? homedir()
  const dshHome = resolveDshHomeDir(input.dshHome, homeDir, process.env, platform)
  const cwd = input.cwd ?? process.cwd()

  let rayHome = input.rayHome
  if (!rayHome && input.ctx) {
    try {
      const candidate = (input.ctx.get('assistantPolicy' as never) as { rayHomeDir?: () => string | undefined } | undefined)?.rayHomeDir?.()
      if (candidate && typeof candidate === 'string') rayHome = candidate
    } catch {
      // Ignore unavailable service.
    }
  }

  const resolvers = new Set<RayHomeResolver>()
  if (rayHome) resolvers.add(() => rayHome)

  const denyResult = resolveUnifiedDenyPaths({
    ...(rayHome !== undefined ? { rayHome } : {}),
    dshHome,
    homeDir,
    platform,
    ...(input.ctx !== undefined ? { ctx: input.ctx } : {}),
    ...(input.extraDenyPaths !== undefined ? { extraDenyPaths: input.extraDenyPaths } : {}),
  })

  const scope = resolveHostIsolationScope(input.ctx, resolvers, {
    cwd,
    denyPaths: denyResult.denyPaths,
    options: {
      platform,
      homeDir,
      dshHome,
      ...(input.extraDenyPaths !== undefined ? { extraDenyPaths: input.extraDenyPaths } : {}),
      ...(input.extraWritableRoots !== undefined ? { extraWritableRoots: input.extraWritableRoots } : {}),
    },
  })

  const sandboxCacheDirs = resolveSandboxCacheDirs(rayHome ?? dshHome, platform)
  const bwrapPath = input.bwrapPath ?? DEFAULT_BWRAP_PATH
  const sandboxExecPath = input.sandboxExecPath ?? DEFAULT_MACOS_SANDBOX_EXEC
  const powershellPath = input.powershellPath ?? DEFAULT_WINDOWS_POWERSHELL

  let usernsProbe: LinuxBwrapUsernsProbeResult | undefined
  if (platform === 'linux') {
    usernsProbe = probeLinuxBwrapUsernsSync(bwrapPath)
  }

  const mcpIsolation = inspectMcpIsolationDiagnostics(input.ctx, dshHome, platform)

  return {
    platform,
    backend,
    defaultOn: true,
    envIsolation: 'clearenv-allowlist',
    ...(usernsProbe !== undefined ? { usernsProbe } : {}),
    ...(platform === 'darwin'
      ? { macosSandboxExec: { path: sandboxExecPath, available: existsSync(sandboxExecPath) } }
      : {}),
    ...(platform === 'win32'
      ? {
          windowsJob: {
            path: powershellPath,
            available: true,
            note: 'Windows enforces Job Object resource limits and env allowlist scrubbing without Linux/macOS filesystem path masking.',
          },
        }
      : {}),
    scope,
    writableRoots: [...scope.writableRoots],
    denyPaths: [...denyResult.denyPaths],
    readOnlyInstallPaths: [...denyResult.readOnlyInstallPaths],
    denySummary: {
      ...(denyResult.summary.rayHome !== undefined ? { rayHome: denyResult.summary.rayHome } : {}),
      dshHome: denyResult.summary.dshHome,
      totalDenyPaths: denyResult.summary.totalDenyPaths,
      extractedKeyPaths: [...denyResult.summary.extractedKeyPaths],
    },
    sandboxCacheDirs,
    mcpIsolation,
  }
}
