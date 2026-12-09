import { lstatSync, readdirSync, readlinkSync, realpathSync, type Dirent } from 'node:fs'
import { homedir, userInfo } from 'node:os'
import { basename, dirname, isAbsolute, join, posix, relative, resolve, sep, win32 } from 'node:path'

export const RAY_HOME_MANIFEST_PROTOCOL = 'ray-home/manifest/v1' as const
export const LEGACY_RAY_HOME_MANIFEST_PROTOCOL = 'ray-home-manifest/v1' as const
export const RAY_BODY_KERNEL_PROTOCOL = 'ray-body-kernel/v1' as const
export const RAY_SELF_MODEL_PROTOCOL = 'ray-self-model/v1' as const
export const RAY_AUTOBIOGRAPHY_PROTOCOL = 'ray-autobiography/v1' as const
export const RAY_TEACHING_PACK_PROTOCOL = 'ray-teaching-pack/v1' as const

export const RAY_DEFAULT_NAME = '文鳐' as const
export const RAY_DEFAULT_ALIASES: readonly string[] = Object.freeze(['Ray', '小鳐'])

export const RAY_KERNEL_DIRNAME = 'kernel' as const
export const RAY_KERNEL_FILENAME = 'kernel.json' as const
export const RAY_KERNEL_PROPOSALS_FILENAME = 'proposals.json' as const
export const RAY_ENERGY_DIRNAME = 'energy' as const
export const RAY_ENERGY_DB_FILENAME = 'energy.sqlite' as const
export const RAY_CREDENTIALS_DIRNAME = 'credentials' as const
export const RAY_CREDENTIALS_KEYCHAIN_DIRNAME = 'credentials-keychain' as const
export const RAY_SELF_DIRNAME = 'self' as const
export const RAY_SELF_MODEL_FILENAME = 'self-model.json' as const
export const RAY_AUTOBIOGRAPHY_FILENAME = 'autobiography.jsonl' as const
export const RAY_MANIFEST_FILENAME = 'manifest.json' as const
export const RAY_TEACHING_PACK_FILENAME = 'teaching-pack.json' as const

export const RAY_HOME_SUBDIRS: readonly string[] = Object.freeze([
  'kernel',
  'self',
  'state',
  'life-stream',
  'episodes',
  'ideas',
  'reflections',
  'energy',
  'credentials',
  'credentials-keychain',
  'plugins',
  'plugins/sources',
  'plugins/artifacts',
])

export const RAY_FREE_ENERGY_DEFAULT_RATIO_BP = 2000 as const
export const RAY_DEFAULT_DAILY_TOKEN_CAP = 1_000_000 as const
export const RAY_DEFAULT_MAX_CONCURRENT_WORKERS = 4 as const
export const RAY_DEFAULT_FREE_ENERGY_RESERVE_RATIO = 0.15 as const
export const RAY_DEFAULT_WIND_DOWN_UTILIZATION_RATIO = 0.85 as const

export type RaySessionRole = 'front-consciousness' | 'worker' | 'worker-free' | 'reflection'

export interface RayKernelFundamentalStance {
  readonly strictOwnerPrecedence: true
  readonly noOwnerHarm: true
  readonly aspirationsUseFreeEnergyOnly: true
}

export interface RayKernelEnergyConfig {
  readonly dailyTokenCap: number
  readonly freeEnergyRatioBp: number
  readonly maxConcurrentWorkers: number
  readonly freeEnergyReserveRatio?: number
  readonly windDownUtilizationRatio?: number
}

export type RayKernelProposalSection =
  | 'energy'
  | 'concurrency'
  | 'side-effects'
  | 'verifier'
  | 'rollback'
  | 'stance'
  | 'writable-roots'

export interface RayKernelChangeProposal {
  readonly proposalId: string
  readonly proposedAt: number
  readonly section: RayKernelProposalSection
  readonly summary: string
  readonly patch: Readonly<Record<string, unknown>>
  readonly reason: string
  readonly status: 'pending' | 'approved' | 'rejected'
  readonly decidedAt?: number
  readonly decidedBy?: string
}

export interface McpServerPolicy {
  readonly trustTier?: 'external' | 'local-readonly'
  readonly allowInTaintedTurn?: boolean
  readonly alwaysRequireApproval?: boolean
  readonly trustedReadOnlyTools?: readonly string[]
  readonly taintsResult?: boolean
}

export interface RayBodyKernel {
  readonly protocol: typeof RAY_BODY_KERNEL_PROTOCOL
  readonly version: number
  readonly updatedAt: number
  readonly fundamentalStance: Readonly<RayKernelFundamentalStance>
  readonly energy: Readonly<RayKernelEnergyConfig>
  readonly extraWritableRoots?: readonly string[]
  readonly mcpServers?: Readonly<Record<string, McpServerPolicy>>
  readonly credentialsExcludedFromRayHome: true
  readonly externalSideEffectsRequireAuthorization: true
  readonly independentVerifierRequired: true
  readonly rollbackEnabled: true
}

export function normalizeMcpServerPolicyMap(raw: unknown): Readonly<Record<string, McpServerPolicy>> | undefined {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) return undefined
  const out: Record<string, McpServerPolicy> = {}
  for (const [rawServer, rawPolicy] of Object.entries(raw as Record<string, unknown>)) {
    const serverName = rawServer.trim()
    if (serverName === '' || rawPolicy === null || typeof rawPolicy !== 'object' || Array.isArray(rawPolicy)) {
      continue
    }
    const rec = rawPolicy as Record<string, unknown>
    const trustTier: 'external' | 'local-readonly' = rec['trustTier'] === 'local-readonly' ? 'local-readonly' : 'external'
    const allowInTaintedTurn = rec['allowInTaintedTurn'] === false ? false : true
    const alwaysRequireApproval = rec['alwaysRequireApproval'] === true
    const taintsResult = rec['taintsResult'] === false ? false : true
    const trustedReadOnlyTools = Array.isArray(rec['trustedReadOnlyTools'])
      ? Object.freeze(
          rec['trustedReadOnlyTools']
            .filter((item): item is string => typeof item === 'string' && item.trim() !== '')
            .map(item => item.trim()),
        )
      : undefined
    out[serverName] = Object.freeze({
      trustTier,
      allowInTaintedTurn,
      alwaysRequireApproval,
      ...(trustedReadOnlyTools !== undefined ? { trustedReadOnlyTools } : {}),
      taintsResult,
    })
  }
  return Object.keys(out).length > 0 ? Object.freeze(out) : undefined
}

export interface RayIdeal {
  readonly id: string
  readonly title: string
  readonly narrative: string
  readonly createdAt: number
  readonly updatedAt: number
}

export interface RayStageGoal {
  readonly id: string
  readonly title: string
  readonly completionCriteria: string
  readonly targetHorizonDays: number
  readonly status: 'active' | 'completed' | 'invalidated'
  readonly progressNote?: string
  readonly createdAt: number
  readonly updatedAt: number
}

export interface RayInterest {
  readonly id: string
  readonly topic: string
  readonly weight: number
  readonly lastActiveAt: number
  readonly source: 'conversation' | 'association' | 'dreaming' | 'web' | 'event'
}

export interface RaySelfModel {
  readonly protocol: typeof RAY_SELF_MODEL_PROTOCOL
  readonly rayId: string
  readonly version: number
  readonly name: string
  readonly aliases: readonly string[]
  readonly selfSummary: string
  readonly persona: string
  readonly values: readonly string[]
  readonly ideals: readonly RayIdeal[]
  readonly stageGoals: readonly RayStageGoal[]
  readonly interests: readonly RayInterest[]
  readonly createdAt: number
  readonly updatedAt: number
  readonly activeVetoedIds?: readonly string[]
}

export type AutobiographyKind =
  | 'bootstrap'
  | 'persona-update'
  | 'name-update'
  | 'aspiration-update'
  | 'reflection'
  | 'skill-adopted'
  | 'plugin-adopted'
  | 'evolution-adopted'
  | 'memory-consolidation'
  | 'wiki-update'
  | 'owner-veto'
  | 'rollback'
  | 'migration'
  | 'kernel-proposal'

export interface RayAutobiographyEntry {
  readonly protocol: typeof RAY_AUTOBIOGRAPHY_PROTOCOL
  readonly entryId: string
  readonly timestamp: number
  readonly kind: AutobiographyKind
  readonly summary: string
  readonly reason: string
  readonly previousSnapshot?: Readonly<Partial<RaySelfModel>>
  readonly targetRef?: string
  readonly vetoedByEntryId?: string
  readonly vetoed?: boolean
}

export const RAY_REVOCABLE_AUTOBIOGRAPHY_KINDS: ReadonlySet<AutobiographyKind> = new Set<AutobiographyKind>([
  'persona-update',
  'name-update',
  'aspiration-update',
  'skill-adopted',
  'plugin-adopted',
  'evolution-adopted',
  'memory-consolidation',
  'wiki-update',
])

export const RAY_NON_REVOCABLE_AUTOBIOGRAPHY_KINDS: ReadonlySet<AutobiographyKind> = new Set<AutobiographyKind>([
  'bootstrap',
  'owner-veto',
  'rollback',
  'migration',
  'kernel-proposal',
  'reflection',
])

export function isRevocableTargetRef(ref: string | undefined): boolean {
  return typeof ref === 'string'
    && /^(?:evolution:|rule:|skill:|plugin:|memory-consolidation:|wiki:)/u.test(ref.trim())
}

export function canonicalRayCapabilityRef(ref: string | undefined): string | undefined {
  if (typeof ref !== 'string') return undefined
  const trimmed = ref.trim()
  if (!trimmed) return undefined
  if (trimmed.startsWith('rule:')) {
    const id = trimmed.slice('rule:'.length).trim()
    return id ? `evolution:${id}` : undefined
  }
  if (trimmed.startsWith('evolution:')) {
    const id = trimmed.slice('evolution:'.length).trim()
    return id ? `evolution:${id}` : undefined
  }
  return trimmed
}

export function capabilityRefFromEntry(entry: RayAutobiographyEntry | undefined): string | undefined {
  if (entry === undefined) return undefined
  if (
    entry.kind === 'skill-adopted'
    || entry.kind === 'plugin-adopted'
    || entry.kind === 'evolution-adopted'
    || entry.kind === 'memory-consolidation'
    || entry.kind === 'wiki-update'
    || isRevocableTargetRef(entry.targetRef)
  ) {
    return entry.targetRef
  }
  return undefined
}

export function matchesRequestedCapabilityTarget(
  candidate: RayAutobiographyEntry,
  requestedCapabilityId: string,
): boolean {
  const isCandidateEligible = candidate.kind === 'skill-adopted'
    || candidate.kind === 'plugin-adopted'
    || candidate.kind === 'evolution-adopted'
    || candidate.kind === 'memory-consolidation'
    || candidate.kind === 'wiki-update'
    || (!RAY_NON_REVOCABLE_AUTOBIOGRAPHY_KINDS.has(candidate.kind) && isRevocableTargetRef(candidate.targetRef))
  if (!isCandidateEligible) return false
  const requestedCanonicalCap = canonicalRayCapabilityRef(requestedCapabilityId)
  if (
    (requestedCanonicalCap !== undefined && canonicalRayCapabilityRef(candidate.targetRef) === requestedCanonicalCap)
    || candidate.targetRef === requestedCapabilityId
  ) {
    return true
  }
  if (
    requestedCapabilityId.startsWith('wiki:')
    && requestedCapabilityId.indexOf(':', 'wiki:'.length) === -1
    && typeof candidate.targetRef === 'string'
  ) {
    return candidate.targetRef.startsWith(`${requestedCapabilityId}:`)
  }
  return false
}

export interface RayCapabilityProvenance {
  readonly origin: 'factory' | 'self' | 'taught'
  readonly teacherRayId?: string
  readonly importedAt?: number
  readonly verificationDigest?: string
}

export interface RayHomeArtifactEntry {
  readonly sha256: string
  readonly bytes: number
  readonly updatedAt: number
}

export interface RayHomeDatabaseEntry {
  readonly plugin: string
  readonly relativePath: string
  readonly sha256?: string
  readonly migratedFrom?: string
  readonly migratedAt?: number
}

export interface RayCredentialHandleDescriptor {
  readonly id: string
  readonly service: string
  readonly label?: string
  readonly required: boolean
}

export interface RayHomeCapabilityEntry {
  readonly kind: 'skill' | 'plugin' | 'tool'
  readonly version: string
  readonly active: boolean
  readonly provenance: Readonly<RayCapabilityProvenance>
}

export interface RayHomeManifest {
  readonly protocol: typeof RAY_HOME_MANIFEST_PROTOCOL
  readonly rayId: string
  readonly schemaVersion: 1
  readonly createdAt: number
  readonly updatedAt: number
  readonly artifacts: Readonly<Record<string, RayHomeArtifactEntry>>
  readonly databases: Readonly<Record<string, RayHomeDatabaseEntry>>
  readonly credentialHandles: readonly RayCredentialHandleDescriptor[]
  readonly capabilities: Readonly<Record<string, RayHomeCapabilityEntry>>
}

export function createDefaultBodyKernel(
  now: number,
  overrides: Partial<RayKernelEnergyConfig> = {},
): RayBodyKernel {
  const dailyTokenCap = typeof overrides.dailyTokenCap === 'number'
    && Number.isFinite(overrides.dailyTokenCap)
    && overrides.dailyTokenCap > 0
    ? Math.trunc(overrides.dailyTokenCap)
    : RAY_DEFAULT_DAILY_TOKEN_CAP
  const freeEnergyRatioBp = typeof overrides.freeEnergyRatioBp === 'number'
    && Number.isFinite(overrides.freeEnergyRatioBp)
    && overrides.freeEnergyRatioBp >= 0
    && overrides.freeEnergyRatioBp <= 10_000
    ? Math.trunc(overrides.freeEnergyRatioBp)
    : RAY_FREE_ENERGY_DEFAULT_RATIO_BP
  const maxConcurrentWorkers = typeof overrides.maxConcurrentWorkers === 'number'
    && Number.isFinite(overrides.maxConcurrentWorkers)
    && overrides.maxConcurrentWorkers >= 1
    ? Math.trunc(overrides.maxConcurrentWorkers)
    : RAY_DEFAULT_MAX_CONCURRENT_WORKERS
  const freeEnergyReserveRatio = typeof overrides.freeEnergyReserveRatio === 'number'
    && Number.isFinite(overrides.freeEnergyReserveRatio)
    && overrides.freeEnergyReserveRatio > 0
    && overrides.freeEnergyReserveRatio < 1
    ? overrides.freeEnergyReserveRatio
    : RAY_DEFAULT_FREE_ENERGY_RESERVE_RATIO
  const windDownUtilizationRatio = typeof overrides.windDownUtilizationRatio === 'number'
    && Number.isFinite(overrides.windDownUtilizationRatio)
    && overrides.windDownUtilizationRatio > 0
    && overrides.windDownUtilizationRatio < 1
    ? overrides.windDownUtilizationRatio
    : RAY_DEFAULT_WIND_DOWN_UTILIZATION_RATIO

  return Object.freeze({
    protocol: RAY_BODY_KERNEL_PROTOCOL,
    version: 1,
    updatedAt: now,
    fundamentalStance: Object.freeze({
      strictOwnerPrecedence: true as const,
      noOwnerHarm: true as const,
      aspirationsUseFreeEnergyOnly: true as const,
    }),
    energy: Object.freeze({
      dailyTokenCap,
      freeEnergyRatioBp,
      maxConcurrentWorkers,
      freeEnergyReserveRatio,
      windDownUtilizationRatio,
    }),
    credentialsExcludedFromRayHome: true as const,
    externalSideEffectsRequireAuthorization: true as const,
    independentVerifierRequired: true as const,
    rollbackEnabled: true as const,
  })
}

function safeOsUserHomeDir(): string | undefined {
  try {
    const dir = userInfo().homedir
    return dir && isAbsolute(dir) ? resolve(dir) : undefined
  } catch {
    return undefined
  }
}

function isAllowedAncestorSymlink(candidate: string, resolved: string): boolean {
  if (candidate === resolved) return false
  if (process.platform === 'darwin' && (candidate === '/tmp' || candidate === '/var' || candidate === '/etc')) {
    return true
  }
  const osHome = safeOsUserHomeDir()
  return osHome !== undefined && candidate === osHome
}

export function canonicalAllowMissingLeaf(targetPath: string): string {
  const resolved = resolve(targetPath)
  let cursor = resolved
  for (;;) {
    try {
      const stat = lstatSync(cursor)
      if (stat.isSymbolicLink() && !isAllowedAncestorSymlink(cursor, resolved)) {
        throw new Error(`Ray Home path must not be a symbolic link (symlink): ${cursor}`)
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') {
        throw error
      }
    }
    const parent = dirname(cursor)
    if (parent === cursor) break
    cursor = parent
  }

  let canonCursor = resolved
  const suffix: string[] = []
  for (;;) {
    try {
      lstatSync(canonCursor)
      return suffix.length === 0
        ? realpathSync(canonCursor)
        : join(realpathSync(canonCursor), ...suffix)
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') {
        throw error
      }
      const parent = dirname(canonCursor)
      if (parent === canonCursor) return resolved
      suffix.unshift(basename(canonCursor))
      canonCursor = parent
    }
  }
}

export function isExplicitlyDisabledRayHome(value: unknown): boolean {
  if (value === false) return true
  if (typeof value !== 'string') return false
  const normalized = value.trim().toLowerCase()
  return normalized === 'false' || normalized === 'disabled' || normalized === 'off'
}

export function defaultUserRayHome(env: NodeJS.ProcessEnv = process.env): string {
  const fromEnv = env['RAY_HOME']
  if (typeof fromEnv === 'string' && fromEnv.trim() !== '' && !isExplicitlyDisabledRayHome(fromEnv) && isAbsolute(fromEnv.trim())) {
    return resolve(fromEnv.trim())
  }
  return resolve(env['HOME'] && isAbsolute(env['HOME']) ? env['HOME'] : homedir(), '.ray')
}

export function resolveConfiguredRayHome(
  configRayHome: string | false | undefined,
  env: NodeJS.ProcessEnv = process.env,
): string | undefined {
  if (isExplicitlyDisabledRayHome(configRayHome)) {
    return undefined
  }
  if (typeof configRayHome === 'string' && configRayHome.trim() !== '') {
    const trimmed = configRayHome.trim()
    if (!isAbsolute(trimmed)) {
      throw new Error(`rayHome must be an absolute path: ${configRayHome}`)
    }
    return canonicalAllowMissingLeaf(trimmed)
  }
  const envRayHome = env['RAY_HOME']
  if (isExplicitlyDisabledRayHome(envRayHome)) {
    return undefined
  }
  if (typeof envRayHome === 'string' && envRayHome.trim() !== '') {
    const trimmed = envRayHome.trim()
    if (!isAbsolute(trimmed)) {
      throw new Error(`RAY_HOME must be an absolute path: ${envRayHome}`)
    }
    return canonicalAllowMissingLeaf(trimmed)
  }
  return canonicalAllowMissingLeaf(defaultUserRayHome(env))
}

export function defaultRayPluginStatePath(
  rayHome: string,
  pluginSlug: string,
  ...segments: string[]
): string {
  return join(rayHome, 'state', pluginSlug, ...segments)
}

const MAX_SYMLINK_DEPTH = 16

function isMissingPathErrno(error: unknown): boolean {
  const code = (error as NodeJS.ErrnoException | undefined)?.code
  return code === 'ENOENT' || code === 'ENOTDIR'
}

function symlinkVisitKey(cursor: string): string {
  try {
    return join(realpathSync(dirname(cursor)), basename(cursor))
  } catch {
    return cursor
  }
}

function resolvePathAllowMissingLeafStrict(
  targetPath: string,
  depth = 0,
  visited: Set<string> = new Set(),
): string | undefined {
  if (depth > MAX_SYMLINK_DEPTH) return undefined
  const resolved = resolve(targetPath)
  let cursor = resolved
  const suffix: string[] = []
  for (;;) {
    try {
      const stat = lstatSync(cursor)
      if (stat.isSymbolicLink()) {
        try {
          const canon = realpathSync(cursor)
          return suffix.length === 0 ? canon : join(canon, ...suffix)
        } catch (realError) {
          if (!isMissingPathErrno(realError)) {
            return undefined
          }
          // Dangling symlink: resolve link target relative to its parent directory.
          const visitKey = symlinkVisitKey(cursor)
          if (visited.has(cursor) || visited.has(visitKey)) {
            return undefined
          }
          let linkTarget: string
          try {
            linkTarget = readlinkSync(cursor)
          } catch {
            return undefined
          }
          const nextVisited = new Set(visited)
          nextVisited.add(cursor)
          nextVisited.add(visitKey)
          const resolvedTarget = isAbsolute(linkTarget)
            ? linkTarget
            : resolve(dirname(cursor), linkTarget)
          const fullTarget = suffix.length === 0 ? resolvedTarget : join(resolvedTarget, ...suffix)
          return resolvePathAllowMissingLeafStrict(fullTarget, depth + 1, nextVisited)
        }
      }
      const canon = realpathSync(cursor)
      return suffix.length === 0 ? canon : join(canon, ...suffix)
    } catch (error) {
      if (!isMissingPathErrno(error)) {
        return undefined
      }
      const parent = dirname(cursor)
      if (parent === cursor) return undefined
      suffix.unshift(basename(cursor))
      cursor = parent
    }
  }
}

function resolvePathAllowMissingLeafNoThrow(targetPath: string): string {
  return resolvePathAllowMissingLeafStrict(targetPath) ?? resolve(targetPath)
}

function rayHomeCandidateRoots(rayHome: string): readonly string[] {
  const resolved = resolve(rayHome)
  const canonical = resolvePathAllowMissingLeafNoThrow(resolved)
  return canonical === resolved ? [resolved] : [resolved, canonical]
}

function isNormalizedPosixAbsolute(value: string): boolean {
  const len = value.length
  if (len === 0 || value.charCodeAt(0) !== 47) return false
  if (len > 1 && value.charCodeAt(len - 1) === 47) return false
  if (value.includes('//') || value.includes('/./') || value.includes('/../')) return false
  if (value.endsWith('/.') || value.endsWith('/..')) return false
  return true
}

export function isPathInsideRoot(rootPath: string, candidatePath: string): boolean {
  if (
    process.platform !== 'win32'
    && isNormalizedPosixAbsolute(rootPath)
    && isNormalizedPosixAbsolute(candidatePath)
  ) {
    if (rootPath === '/') return true
    if (candidatePath === rootPath) return true
    return candidatePath.length > rootPath.length
      && candidatePath.charCodeAt(rootPath.length) === 47
      && candidatePath.startsWith(rootPath)
  }
  if (!isAbsolute(rootPath) || !isAbsolute(candidatePath)) return false
  const resolvedRoot = resolve(rootPath)
  const resolvedCandidate = resolve(candidatePath)
  if (resolvedRoot === resolvedCandidate) return true
  const rel = relative(resolvedRoot, resolvedCandidate)
  return rel !== '' && rel !== '..' && !rel.startsWith(`..${sep}`) && !isAbsolute(rel)
}

function isCandidateUnderSubdir(rayHome: string, subdir: string, candidatePath: string): boolean {
  if (!isAbsolute(rayHome) || !isAbsolute(candidatePath)) return false
  const candidateResolved = resolve(candidatePath)
  const candidateReal = resolvePathAllowMissingLeafNoThrow(candidatePath)
  for (const homeRoot of rayHomeCandidateRoots(rayHome)) {
    const subRoot = resolve(homeRoot, subdir)
    if (isPathInsideRoot(subRoot, candidateResolved) || isPathInsideRoot(subRoot, candidateReal)) {
      return true
    }
  }
  return false
}

export function isRayKernelPath(rayHome: string, candidatePath: string): boolean {
  return isCandidateUnderSubdir(rayHome, RAY_KERNEL_DIRNAME, candidatePath)
}

export function isRayEnergyPath(rayHome: string, candidatePath: string): boolean {
  if (isCandidateUnderSubdir(rayHome, RAY_ENERGY_DIRNAME, candidatePath)) return true
  if (!isAbsolute(rayHome) || !isAbsolute(candidatePath)) return false
  const candidateResolved = resolve(candidatePath)
  const candidateReal = resolvePathAllowMissingLeafNoThrow(candidatePath)
  for (const homeRoot of rayHomeCandidateRoots(rayHome)) {
    for (const candidate of [candidateResolved, candidateReal]) {
      if (isPathInsideRoot(homeRoot, candidate) && /^energy\.sqlite(?:-(?:wal|shm|journal))?$/iu.test(basename(candidate))) {
        return true
      }
    }
  }
  return false
}

export function isRayCredentialPath(rayHome: string, candidatePath: string): boolean {
  if (isCandidateUnderSubdir(rayHome, RAY_CREDENTIALS_DIRNAME, candidatePath)) return true
  if (isCandidateUnderSubdir(rayHome, 'credentials-keychain', candidatePath)) return true
  if (!isAbsolute(rayHome) || !isAbsolute(candidatePath)) return false
  const candidateResolved = resolve(candidatePath)
  const candidateReal = resolvePathAllowMissingLeafNoThrow(candidatePath)
  for (const homeRoot of rayHomeCandidateRoots(rayHome)) {
    for (const candidate of [candidateResolved, candidateReal]) {
      if (!isPathInsideRoot(homeRoot, candidate)) continue
      const rel = relative(homeRoot, candidate).replaceAll('\\', '/')
      if (/(?:^|\/)(?:\.env(?:\.[^/]+)?|[^/]+\.(?:key|pem|p12|pfx))$/iu.test(rel)) {
        return true
      }
    }
  }
  return false
}

function isCandidateProtectedUnderRoots(
  homeRoots: readonly string[],
  candidateResolved: string,
  candidateReal: string,
): boolean {
  for (const homeRoot of homeRoots) {
    const resolvedInside = isPathInsideRoot(homeRoot, candidateResolved)
    const realInside = candidateReal === candidateResolved
      ? resolvedInside
      : isPathInsideRoot(homeRoot, candidateReal)
    if (!resolvedInside && !realInside) continue
    for (const candidate of candidateReal === candidateResolved ? [candidateResolved] : [candidateResolved, candidateReal]) {
      if (!isPathInsideRoot(homeRoot, candidate)) continue
      const rel = relative(homeRoot, candidate).replaceAll('\\', '/')
      const firstSeg = rel.split('/', 1)[0]
      if (
        firstSeg === RAY_KERNEL_DIRNAME
        || firstSeg === RAY_ENERGY_DIRNAME
        || firstSeg === RAY_CREDENTIALS_DIRNAME
        || firstSeg === 'credentials-keychain'
      ) {
        return true
      }
      if (/^energy\.sqlite(?:-(?:wal|shm|journal))?$/iu.test(basename(candidate))) {
        return true
      }
      if (/(?:^|\/)(?:\.env(?:\.[^/]+)?|[^/]+\.(?:key|pem|p12|pfx))$/iu.test(rel)) {
        return true
      }
    }
  }
  return false
}

export function isRayProtectedPath(rayHome: string, candidatePath: string): boolean {
  if (!isAbsolute(rayHome) || !isAbsolute(candidatePath)) return false
  const homeRoots = rayHomeCandidateRoots(rayHome)
  const candidateResolved = resolve(candidatePath)
  const candidateReal = resolvePathAllowMissingLeafNoThrow(candidatePath)
  return isCandidateProtectedUnderRoots(homeRoots, candidateResolved, candidateReal)
}

function resolveHomeDirForTilde(
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): string {
  const envHome = platform === 'win32'
    ? (env['USERPROFILE'] || env['HOME'])
    : env['HOME']
  if (typeof envHome === 'string' && envHome.trim() !== '' && isAbsolute(envHome.trim())) {
    return resolve(envHome.trim())
  }
  return resolve(homedir())
}

export function expandTildeHomePrefix(
  rawPath: string,
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): string {
  if (rawPath === '~' || rawPath.startsWith('~/') || (platform === 'win32' && rawPath.startsWith('~\\'))) {
    return `${resolveHomeDirForTilde(env, platform)}${rawPath.slice(1)}`
  }
  return rawPath
}

const RAY_CREDENTIAL_BASENAME_RE = /^(?:\.env(?:\.[^/]+)?|[^/]+\.(?:key|pem|p12|pfx)|energy\.sqlite(?:-(?:wal|shm|journal))?)$/iu
const RAY_PROTECTED_WALK_SKIP_DIRS = new Set([
  RAY_KERNEL_DIRNAME,
  RAY_ENERGY_DIRNAME,
  RAY_CREDENTIALS_DIRNAME,
  RAY_CREDENTIALS_KEYCHAIN_DIRNAME,
  'node_modules',
  '.git',
  'tmp',
  'evidence',
])

function collectExistingCredentialFilesInRayHome(homeRoot: string, paths: Set<string>, depth = 0): void {
  if (depth > 6) return
  let entries: Dirent[]
  try {
    entries = readdirSync(homeRoot, { withFileTypes: true })
  } catch {
    return
  }
  for (const entry of entries) {
    if (entry.isSymbolicLink()) continue
    const full = resolve(homeRoot, entry.name)
    if (entry.isDirectory()) {
      if (depth === 0 && RAY_PROTECTED_WALK_SKIP_DIRS.has(entry.name)) continue
      if (entry.name === 'node_modules' || entry.name === '.git') continue
      collectExistingCredentialFilesInRayHome(full, paths, depth + 1)
    } else if (entry.isFile() && RAY_CREDENTIAL_BASENAME_RE.test(entry.name)) {
      paths.add(full)
      paths.add(resolvePathAllowMissingLeafNoThrow(full))
    }
  }
}

export function getRayProtectedPaths(rayHome: string): readonly string[] {
  if (!isAbsolute(rayHome)) {
    throw new Error(`rayHome must be an absolute path: ${rayHome}`)
  }
  const paths = new Set<string>()
  for (const homeRoot of rayHomeCandidateRoots(rayHome)) {
    for (const subdir of [
      RAY_KERNEL_DIRNAME,
      RAY_ENERGY_DIRNAME,
      RAY_CREDENTIALS_DIRNAME,
      RAY_CREDENTIALS_KEYCHAIN_DIRNAME,
    ]) {
      const target = resolve(homeRoot, subdir)
      paths.add(target)
      paths.add(resolvePathAllowMissingLeafNoThrow(target))
    }
    collectExistingCredentialFilesInRayHome(homeRoot, paths)
  }
  return Object.freeze([...paths].sort((a, b) => a.length - b.length || a.localeCompare(b)))
}

export const RAY_WRITABLE_SUBTREE_RELPATHS: readonly string[] = Object.freeze([
  'plugins/sources',
  'tmp',
  'tmp/sandbox-cache',
  'state/assistant-work-items/work',
])

export function getRayWritableSubtrees(rayHome: string): readonly string[] {
  if (!isAbsolute(rayHome)) {
    throw new Error(`rayHome must be an absolute path: ${rayHome}`)
  }
  const canonHome = resolvePathAllowMissingLeafNoThrow(rayHome)
  const out = new Set<string>()
  for (const rel of RAY_WRITABLE_SUBTREE_RELPATHS) {
    out.add(resolve(canonHome, rel))
  }
  return Object.freeze([...out].sort((a, b) => a.length - b.length || a.localeCompare(b)))
}

export function normalizeKernelExtraWritableRoots(raw: unknown): readonly string[] {
  if (!Array.isArray(raw)) return Object.freeze([])
  const out = new Set<string>()
  for (const entry of raw) {
    if (typeof entry !== 'string') continue
    const trimmed = entry.trim()
    if (!trimmed || trimmed.includes('\0') || !isAbsolute(trimmed)) continue
    const resolved = resolve(trimmed)
    if (resolved === '/' || resolved === '/etc' || resolved === '/usr' || resolved === '/bin' || resolved === '/sbin' || resolved === '/lib' || resolved === '/lib64' || resolved === '/opt' || resolved === '/var' || resolved === '/tmp' || resolved === '/home' || resolved === '/Users') {
      continue
    }
    const osHome = safeOsUserHomeDir()
    if (osHome !== undefined && resolved === osHome) continue
    out.add(resolved)
  }
  return Object.freeze([...out].sort((a, b) => a.length - b.length || a.localeCompare(b)))
}

const FIXED_OVERBROAD_POSIX_WRITABLE_ROOTS = new Set([
  '/',
  '/bin',
  '/boot',
  '/data00',
  '/dev',
  '/etc',
  '/home',
  '/lib',
  '/lib64',
  '/opt',
  '/private',
  '/private/etc',
  '/private/tmp',
  '/private/var',
  '/proc',
  '/root',
  '/run',
  '/sbin',
  '/sys',
  '/System',
  '/tmp',
  '/Users',
  '/usr',
  '/var',
])

function isWin32StylePath(candidate: string, platform: NodeJS.Platform): boolean {
  return platform === 'win32' && (process.platform === 'win32' || /^[A-Za-z]:/u.test(candidate))
}

function isPathWithinOrEqualForPlatform(
  candidate: string,
  root: string,
  platform: NodeJS.Platform,
): boolean {
  const api = isWin32StylePath(candidate, platform) || isWin32StylePath(root, platform) ? win32 : posix
  const rel = api.relative(root, candidate)
  return rel === '' || (!rel.startsWith('..') && !api.isAbsolute(rel))
}

function resolveAllowMissingForPlatformStrict(target: string, platform: NodeJS.Platform): string | undefined {
  if (platform === 'win32' || process.platform === 'win32') return target
  return resolvePathAllowMissingLeafStrict(target)
}

export function isDisallowedIsolationHomeSubpath(
  candidate: string,
  resolved: string,
  rayHome: string | undefined,
  dshHome: string,
  platform: NodeJS.Platform = process.platform,
): boolean {
  if (
    resolveAllowMissingForPlatformStrict(candidate, platform) === undefined
    || resolveAllowMissingForPlatformStrict(resolved, platform) === undefined
  ) {
    return true
  }
  const pathApi = isWin32StylePath(dshHome, platform) || isWin32StylePath(candidate, platform) ? win32 : posix
  const allowedRaySubtrees: string[] = []
  if (rayHome) {
    const realRay = resolveAllowMissingForPlatformStrict(rayHome, platform)
    if (realRay === undefined) return true
    for (const r of [rayHome, realRay]) {
      for (const rel of RAY_WRITABLE_SUBTREE_RELPATHS) {
        allowedRaySubtrees.push(pathApi.join(r, ...rel.split('/')))
      }
    }
    if (platform !== 'win32' && process.platform !== 'win32' && isAbsolute(rayHome)) {
      try {
        for (const sub of getRayWritableSubtrees(rayHome)) {
          allowedRaySubtrees.push(sub)
        }
      } catch {
        // Ignore non-native path formats.
      }
    }
    const insideRay = isPathWithinOrEqualForPlatform(candidate, rayHome, platform)
      || isPathWithinOrEqualForPlatform(resolved, rayHome, platform)
      || isPathWithinOrEqualForPlatform(candidate, realRay, platform)
      || isPathWithinOrEqualForPlatform(resolved, realRay, platform)
    if (insideRay) {
      const inAllowedRaySubtree = allowedRaySubtrees.some(sub =>
        isPathWithinOrEqualForPlatform(candidate, sub, platform)
        || isPathWithinOrEqualForPlatform(resolved, sub, platform),
      )
      if (!inAllowedRaySubtree) return true
    }
  }

  const realDsh = resolveAllowMissingForPlatformStrict(dshHome, platform)
  if (realDsh === undefined) return true
  const allowedDshSubtrees: string[] = [...allowedRaySubtrees]
  for (const dh of [dshHome, realDsh]) {
    allowedDshSubtrees.push(
      pathApi.join(dh, 'assistant-workspace'),
      pathApi.join(dh, 'tmp', 'sandbox-tmp'),
      pathApi.join(dh, 'tmp', 'sandbox-cache'),
    )
  }
  const insideDsh = isPathWithinOrEqualForPlatform(candidate, dshHome, platform)
    || isPathWithinOrEqualForPlatform(resolved, dshHome, platform)
    || isPathWithinOrEqualForPlatform(candidate, realDsh, platform)
    || isPathWithinOrEqualForPlatform(resolved, realDsh, platform)
  if (insideDsh) {
    const inAllowedDshSubtree = allowedDshSubtrees.some(sub =>
      isPathWithinOrEqualForPlatform(candidate, sub, platform)
      || isPathWithinOrEqualForPlatform(resolved, sub, platform),
    )
    if (!inAllowedDshSubtree) return true
  }
  return false
}

export function isOverbroadIsolationWritableRoot(
  candidate: string,
  homeDir: string,
  rayHome: string | undefined,
  dshHome: string,
  platform: NodeJS.Platform = process.platform,
): boolean {
  const resolved = resolveAllowMissingForPlatformStrict(candidate, platform)
  if (resolved === undefined) return true
  if (isWin32StylePath(candidate, platform)) {
    if (/^[A-Za-z]:\\?$/u.test(candidate)) return true
    if (candidate === homeDir) return true
    if (rayHome && candidate === rayHome) return true
    if (candidate === dshHome) return true
    if (isDisallowedIsolationHomeSubpath(candidate, resolved, rayHome, dshHome, platform)) return true
    return false
  }
  if (FIXED_OVERBROAD_POSIX_WRITABLE_ROOTS.has(candidate) || FIXED_OVERBROAD_POSIX_WRITABLE_ROOTS.has(resolved)) {
    return true
  }
  const realHome = resolveAllowMissingForPlatformStrict(homeDir, platform) ?? homeDir
  if (candidate === homeDir || resolved === homeDir || candidate === realHome || resolved === realHome) return true
  const osHome = safeOsUserHomeDir()
  if (osHome !== undefined) {
    const realOsHome = resolveAllowMissingForPlatformStrict(osHome, platform) ?? osHome
    if (candidate === osHome || resolved === osHome || candidate === realOsHome || resolved === realOsHome) {
      return true
    }
  }
  if (isDisallowedIsolationHomeSubpath(candidate, resolved, rayHome, dshHome, platform)) return true
  return false
}

export function filterKernelExtraWritableRoots(
  raw: unknown,
  context: {
    readonly homeDir: string
    readonly rayHome?: string
    readonly dshHome: string
    readonly platform?: NodeJS.Platform
  },
): readonly string[] {
  if (!Array.isArray(raw)) return Object.freeze([])
  const platform = context.platform ?? process.platform
  const out = new Set<string>()
  for (const entry of raw) {
    if (typeof entry !== 'string') continue
    const trimmed = entry.trim()
    if (!trimmed || trimmed.includes('\0')) continue
    const useWin = isWin32StylePath(trimmed, platform)
    if (!useWin && trimmed.includes('\\')) continue
    const api = useWin ? win32 : posix
    if (!api.isAbsolute(trimmed)) continue
    const resolved = api.resolve(trimmed)
    if (
      isOverbroadIsolationWritableRoot(resolved, context.homeDir, context.rayHome, context.dshHome, platform)
    ) {
      continue
    }
    const real = resolveAllowMissingForPlatformStrict(resolved, platform)
    if (real === undefined) {
      continue
    }
    if (
      real !== resolved
      && isOverbroadIsolationWritableRoot(real, context.homeDir, context.rayHome, context.dshHome, platform)
    ) {
      continue
    }
    out.add(resolved)
  }
  return Object.freeze([...out].sort((a, b) => a.length - b.length || a.localeCompare(b)))
}

function extractCommandPathTokens(normalizedCommand: string): string[] {
  return normalizedCommand
    .split(/[\s"'`=;<>|&(){},]+/u)
    .map(tok => tok.trim())
    .filter(tok => tok !== '' && (tok.includes('/') || tok.includes('.') || tok === '~' || tok.startsWith('$')))
}

function expandTokenPathCandidates(token: string, rayHome: string): string[] {
  let candidate = token.trim()
  if (candidate.startsWith('file:///')) {
    candidate = candidate.slice('file://'.length)
  } else if (candidate.startsWith('file://~')) {
    candidate = candidate.slice('file://'.length)
  }
  const out = new Set<string>()
  const addExpanded = (raw: string): void => {
    const tildeExpanded = expandTildeHomePrefix(raw)
    out.add(tildeExpanded)
  }
  addExpanded(candidate)

  const homeDir = resolveHomeDirForTilde()
  for (const [pattern, replacement] of [
    [/^\$\{RAY_HOME\}(?=\/|$)/u, rayHome],
    [/^\$RAY_HOME(?=\/|$)/u, rayHome],
    [/^\$\{HOME\}(?=\/|$)/u, homeDir],
    [/^\$HOME(?=\/|$)/u, homeDir],
  ] as const) {
    if (pattern.test(candidate)) {
      addExpanded(candidate.replace(pattern, replacement))
    }
  }
  return [...out]
}

function splitShellCommandSegments(normalizedCommand: string): string[] {
  return normalizedCommand
    .split(/&&|\|\||[;|&`\r\n]+/u)
    .map(seg => seg.trim())
    .filter(Boolean)
}

function tokenizeSegmentArgs(raw: string): string[] {
  const tokens: string[] = []
  const tokenRe = /"([^"]*)"|'([^']*)'|(\S+)/gu
  let tokMatch: RegExpExecArray | null
  while ((tokMatch = tokenRe.exec(raw)) !== null) {
    tokens.push(tokMatch[1] ?? tokMatch[2] ?? tokMatch[3] ?? '')
  }
  return tokens
}

function resolveSegmentTargetDirs(
  target: string,
  currentDirs: readonly string[],
  rayHome: string,
): string[] | undefined {
  if (target === '' || target === '-') return undefined
  const nextDirs = new Set<string>()
  for (const candidate of expandTokenPathCandidates(target, rayHome)) {
    if (isAbsolute(candidate)) {
      const resolved = resolve(candidate)
      nextDirs.add(resolved)
      nextDirs.add(resolvePathAllowMissingLeafNoThrow(resolved))
    } else {
      for (const base of currentDirs) {
        const resolved = resolve(base, candidate)
        nextDirs.add(resolved)
        nextDirs.add(resolvePathAllowMissingLeafNoThrow(resolved))
      }
    }
  }
  return nextDirs.size > 0 ? [...nextDirs] : undefined
}

function resolveSegmentCdDirs(
  segment: string,
  currentDirs: readonly string[],
  rayHome: string,
): { dirs: string[]; persist: boolean } | undefined {
  const cleaned = segment.replace(/^\(+\s*/u, '').replace(/\s*\)+$/u, '').trim()
  const match = /^(?:cd|pushd)(?:\s+(.*))?$/u.exec(cleaned)
  if (match) {
    const rawArgs = (match[1] ?? '').trim()
    if (rawArgs === '') {
      const homeDir = resolveHomeDirForTilde()
      return { dirs: [homeDir, resolvePathAllowMissingLeafNoThrow(homeDir)], persist: true }
    }
    const tokens = tokenizeSegmentArgs(rawArgs)
    const target = tokens.find(t => t !== '' && !t.startsWith('-') && t !== '--')
    if (!target) {
      const homeDir = resolveHomeDirForTilde()
      return { dirs: [homeDir, resolvePathAllowMissingLeafNoThrow(homeDir)], persist: true }
    }
    const resolved = resolveSegmentTargetDirs(target, currentDirs, rayHome)
    return resolved ? { dirs: resolved, persist: true } : undefined
  }

  const envMatch = /^(?:command\s+)?env(?:\s+(.*))?$/u.exec(cleaned)
  if (envMatch && envMatch[1]) {
    const tokens = tokenizeSegmentArgs(envMatch[1])
    let envTarget: string | undefined
    for (let i = 0; i < tokens.length; i += 1) {
      const tok = tokens[i] ?? ''
      if (tok === '--') break
      if (tok === '-C' || tok === '--chdir') {
        envTarget = tokens[i + 1]
        i += 1
        continue
      }
      if (tok.startsWith('--chdir=')) {
        envTarget = tok.slice('--chdir='.length)
        continue
      }
      if (/^-[A-Za-z]*C$/u.test(tok)) {
        envTarget = tokens[i + 1]
        i += 1
        continue
      }
      const inlineMatch = /^-[A-Za-z]*C(.+)$/u.exec(tok)
      if (inlineMatch) {
        envTarget = inlineMatch[1]
        continue
      }
      if (tok.startsWith('-')) {
        if ((tok === '-u' || tok === '--unset' || tok === '-S' || tok === '--split-string') && i + 1 < tokens.length) {
          i += 1
        }
        continue
      }
      if (/^[A-Za-z_][A-Za-z0-9_]*=/u.test(tok)) continue
      break
    }
    if (envTarget !== undefined) {
      const resolved = resolveSegmentTargetDirs(envTarget, currentDirs, rayHome)
      return resolved ? { dirs: resolved, persist: false } : undefined
    }
  }

  return undefined
}

function commandSegmentReferencesPath(
  normalizedCommand: string,
  rayHome: string,
  workspace: string | undefined,
  matcher: (candidatePath: string) => boolean,
  bareSubdirPattern: RegExp,
): boolean {
  const initialDirs = new Set<string>()
  if (workspace !== undefined && isAbsolute(workspace)) {
    const resolvedWorkspace = resolve(workspace)
    const realWorkspace = resolvePathAllowMissingLeafNoThrow(resolvedWorkspace)
    initialDirs.add(resolvedWorkspace)
    initialDirs.add(realWorkspace)
  }

  let currentDirs = [...initialDirs]
  const homeRoots = rayHomeCandidateRoots(rayHome)

  for (const segment of splitShellCommandSegments(normalizedCommand)) {
    const dirChange = resolveSegmentCdDirs(segment, currentDirs, rayHome)
    const segmentDirs = dirChange && !dirChange.persist
      ? [...new Set([...currentDirs, ...dirChange.dirs])]
      : currentDirs
    for (const token of extractCommandPathTokens(segment)) {
      for (const expanded of expandTokenPathCandidates(token, rayHome)) {
        if (isAbsolute(expanded)) {
          if (matcher(expanded)) return true
        } else {
          for (const base of segmentDirs) {
            if (matcher(resolve(base, expanded))) return true
          }
        }
      }
    }
    if (segmentDirs.some(dir => homeRoots.some(homeRoot => dir === homeRoot || isPathInsideRoot(homeRoot, dir)))) {
      if (bareSubdirPattern.test(segment)) {
        return true
      }
    }
    if (dirChange && dirChange.persist) {
      currentDirs = dirChange.dirs
    }
  }
  return false
}

export function commandReferencesRayKernel(
  command: string,
  rayHome: string,
  workspace?: string,
): boolean {
  if (typeof command !== 'string' || command.trim() === '') return false
  const normalizedCommand = command.replaceAll('\\', '/')
  for (const homeRoot of rayHomeCandidateRoots(rayHome)) {
    const kernelRoot = resolve(homeRoot, RAY_KERNEL_DIRNAME)
    const normalizedKernelRoot = kernelRoot.replaceAll('\\', '/')
    if (normalizedCommand.includes(normalizedKernelRoot)) return true
    const kernelJsonPath = resolve(kernelRoot, RAY_KERNEL_FILENAME).replaceAll('\\', '/')
    const proposalsJsonPath = resolve(kernelRoot, RAY_KERNEL_PROPOSALS_FILENAME).replaceAll('\\', '/')
    if (normalizedCommand.includes(kernelJsonPath) || normalizedCommand.includes(proposalsJsonPath)) return true
  }
  if (/(\$RAY_HOME|\$\{RAY_HOME\}|~\/\.ray)\/kernel(?:\b|\/)/iu.test(normalizedCommand)) return true
  if (/(?:^|[\s"'=/])(?:\.\.\/)+(?:[^/\s"'`]+\/)*kernel(?:\/(?:kernel|proposals)\.json|\/|$)/iu.test(normalizedCommand)) {
    return true
  }
  return commandSegmentReferencesPath(
    normalizedCommand,
    rayHome,
    workspace,
    candidate => isRayKernelPath(rayHome, candidate),
    /(?:^|[\s"'=/])kernel(?:\/(?:kernel|proposals)\.json|\/|\b)/u,
  )
}

export function commandReferencesRayProtectedPath(
  command: string,
  rayHome: string,
  workspace?: string,
): boolean {
  if (commandReferencesRayKernel(command, rayHome, workspace)) return true
  if (typeof command !== 'string' || command.trim() === '') return false
  const normalizedCommand = command.replaceAll('\\', '/')
  for (const homeRoot of rayHomeCandidateRoots(rayHome)) {
    for (const subdir of [RAY_ENERGY_DIRNAME, RAY_CREDENTIALS_DIRNAME, RAY_CREDENTIALS_KEYCHAIN_DIRNAME]) {
      const subRoot = resolve(homeRoot, subdir).replaceAll('\\', '/')
      if (normalizedCommand.includes(subRoot)) return true
    }
  }
  if (/(\$RAY_HOME|\$\{RAY_HOME\}|~\/\.ray)\/(?:energy|credentials(?:-keychain)?)(?:\b|\/)/iu.test(normalizedCommand)) {
    return true
  }
  if (/\benergy\.sqlite(?:-(?:wal|shm|journal))?\b/iu.test(normalizedCommand)) {
    return true
  }
  if (/(?:^|[\s"'=/])(?:\.\.\/)+(?:[^/\s"'`]+\/)*(?:kernel|energy|credentials(?:-keychain)?)(?:\/|$)/iu.test(normalizedCommand)) {
    return true
  }
  return commandSegmentReferencesPath(
    normalizedCommand,
    rayHome,
    workspace,
    candidate => isRayProtectedPath(rayHome, candidate),
    /(?:^|[\s"'=/])(?:kernel|energy|credentials(?:-keychain)?)(?:\/|\b)/u,
  )
}

export function isWithinAllowedHomes(
  candidatePath: string,
  dshHome: string | null,
  rayHome?: string | null,
): boolean {
  if (!isAbsolute(candidatePath)) return false
  if (dshHome !== null && isPathInsideRoot(dshHome, candidatePath)) return true
  if (rayHome !== undefined && rayHome !== null && rayHome !== '' && isPathInsideRoot(rayHome, candidatePath)) {
    return true
  }
  return false
}

export interface RayTeachingPluginDescriptor {
  readonly slug: string
  readonly version: string
  readonly kind: 'service' | 'channel' | 'ui' | 'tool'
  readonly entryFile: string
  readonly sourceRelDir: string
  readonly config?: Readonly<Record<string, unknown>>
  readonly precondition?: Readonly<Record<string, unknown>>
}

export interface RayTeachingSkillDescriptor {
  readonly skillId: string
  readonly version: string
  readonly relDir: string
}

export interface RayTeachingPackManifest {
  readonly protocol: typeof RAY_TEACHING_PACK_PROTOCOL
  readonly packId: string
  readonly exportedAt: number
  readonly teacher: Readonly<{
    rayId: string
    name: string
  }>
  readonly credentialsExcluded: true
  readonly files: Readonly<Record<string, Readonly<{ sha256: string; bytes: number }>>>
  readonly capabilities: Readonly<Record<string, RayHomeCapabilityEntry>>
  readonly plugins: readonly RayTeachingPluginDescriptor[]
  readonly skills: readonly RayTeachingSkillDescriptor[]
  readonly stats: Readonly<{
    pluginsCount: number
    skillsCount: number
    memoriesCount: number
    episodesCount: number
    turnsCount: number
    reflectionsCount: number
  }>
}

export interface RayTeachingExportResult {
  readonly ok: true
  readonly sourceRayHome: string
  readonly destination: string
  readonly packId: string
  readonly teacherRayId: string
  readonly teacherName: string
  readonly credentialsExcluded: true
  readonly fileCount: number
  readonly stats: RayTeachingPackManifest['stats']
}

export interface RayTeachingImportResult {
  readonly ok: true
  readonly source: string
  readonly rayHome: string
  readonly packId: string
  readonly teacher: Readonly<{ rayId: string; name: string }>
  readonly recipientRayId: string
  readonly recipientName: string
  readonly alreadyImported: boolean
  readonly identityPreserved: true
  readonly adoptedCapabilities: readonly string[]
  readonly keptExistingCapabilities: readonly string[]
  readonly verifiedPlugins: readonly string[]
  readonly importedMemories: number
  readonly importedEpisodes: number
  readonly importedReflections: number
}

/** Compare semver-like version strings (`> 0` means `left` is newer than `right`). */
export function compareRayCapabilityVersions(left: string, right: string): number {
  const cleanLeft = left.trim().replace(/^v/iu, '')
  const cleanRight = right.trim().replace(/^v/iu, '')
  if (cleanLeft === cleanRight) return 0
  const [leftCore = '', leftPre] = cleanLeft.split('-', 2)
  const [rightCore = '', rightPre] = cleanRight.split('-', 2)
  const lParts = leftCore.split('.').map(n => Number.parseInt(n, 10))
  const rParts = rightCore.split('.').map(n => Number.parseInt(n, 10))
  const maxLen = Math.max(lParts.length, rParts.length)
  for (let i = 0; i < maxLen; i += 1) {
    const lv = Number.isFinite(lParts[i]) ? lParts[i]! : 0
    const rv = Number.isFinite(rParts[i]) ? rParts[i]! : 0
    if (lv !== rv) return lv > rv ? 1 : -1
  }
  if (leftPre === undefined && rightPre !== undefined) return 1
  if (leftPre !== undefined && rightPre === undefined) return -1
  return cleanLeft.localeCompare(cleanRight)
}
