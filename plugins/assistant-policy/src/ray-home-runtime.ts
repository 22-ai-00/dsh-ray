import { createHash, randomUUID } from 'node:crypto'
import {
  chmodSync,
  cpSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  realpathSync,
  renameSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { basename, dirname, isAbsolute, join, relative, resolve } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { Context } from '@deepseek-ai/cordis'
import { createUserMessage, type ContextFormed, type UserMessage } from '@deepseek-ai/dsh-llm'
import type { Session, SessionSeq } from '@deepseek-ai/dsh-session'
import {
  defineTool,
  type PostToolDecision,
  type ToolExecution,
  type ToolExecutionResult,
} from '@deepseek-ai/dsh-tools'

type ToolValue = Extract<ToolExecutionResult, { readonly isError: false }>['value']
type PostToolContent = ToolExecutionResult['content']

declare module '@deepseek-ai/dsh-llm' {
  interface MessageSourceMap {
    'ray-status-meter': { kind: 'ray-status-meter' } & ContextFormed
  }
}
import { runOsIsolatedTeachingPluginTrial } from './isolated-plugin-trial.js'
import {
  RayEnergyRuntime,
  type RayEnergyBudgetCheck,
  type RayEnergyDailySnapshot,
  type RayEnergyTotalsSnapshot,
  type RayGrowthEventInput,
  type RayKernelGrowthReport,
} from './ray-energy-runtime.js'
import {
  LEGACY_RAY_HOME_MANIFEST_PROTOCOL,
  RAY_AUTOBIOGRAPHY_FILENAME,
  RAY_AUTOBIOGRAPHY_PROTOCOL,
  RAY_BODY_KERNEL_PROTOCOL,
  RAY_CREDENTIALS_DIRNAME,
  RAY_CREDENTIALS_KEYCHAIN_DIRNAME,
  RAY_DEFAULT_ALIASES,
  RAY_DEFAULT_DAILY_TOKEN_CAP,
  RAY_DEFAULT_FREE_ENERGY_RESERVE_RATIO,
  RAY_DEFAULT_MAX_CONCURRENT_WORKERS,
  RAY_DEFAULT_NAME,
  RAY_DEFAULT_WIND_DOWN_UTILIZATION_RATIO,
  RAY_ENERGY_DB_FILENAME,
  RAY_ENERGY_DIRNAME,
  RAY_FREE_ENERGY_DEFAULT_RATIO_BP,
  RAY_HOME_MANIFEST_PROTOCOL,
  RAY_HOME_SUBDIRS,
  RAY_KERNEL_DIRNAME,
  RAY_KERNEL_FILENAME,
  RAY_KERNEL_PROPOSALS_FILENAME,
  RAY_MANIFEST_FILENAME,
  RAY_NON_REVOCABLE_AUTOBIOGRAPHY_KINDS,
  RAY_REVOCABLE_AUTOBIOGRAPHY_KINDS,
  RAY_SELF_DIRNAME,
  RAY_SELF_MODEL_FILENAME,
  RAY_SELF_MODEL_PROTOCOL,
  RAY_TEACHING_PACK_FILENAME,
  RAY_TEACHING_PACK_PROTOCOL,
  canonicalAllowMissingLeaf,
  canonicalRayCapabilityRef,
  capabilityRefFromEntry,
  commandReferencesRayKernel,
  commandReferencesRayProtectedPath,
  compareRayCapabilityVersions,
  createDefaultBodyKernel,
  defaultUserRayHome,
  expandTildeHomePrefix,
  isExplicitlyDisabledRayHome,
  isPathInsideRoot,
  isRayKernelPath,
  isRayProtectedPath,
  isRevocableTargetRef,
  matchesRequestedCapabilityTarget,
  normalizeKernelExtraWritableRoots,
  normalizeMcpServerPolicyMap,
  registerCatalogAwareTool,
  resolveConfiguredRayHome,
  type AutobiographyKind,
  type McpServerPolicy,
  type RayAutobiographyEntry,
  type RayBodyKernel,
  type RayCapabilityProvenance,
  type RayCredentialHandleDescriptor,
  type RayHomeArtifactEntry,
  type RayHomeCapabilityEntry,
  type RayHomeDatabaseEntry,
  type RayHomeManifest,
  type RayIdeal,
  type RayInterest,
  type RayKernelChangeProposal,
  type RayKernelEnergyConfig,
  type RayKernelProposalSection,
  type RaySelfModel,
  type RaySessionRole,
  type RayStageGoal,
  type RayTeachingExportResult,
  type RayTeachingImportResult,
  type RayTeachingPackManifest,
  type RayTeachingPluginDescriptor,
  type RayTeachingSkillDescriptor,
} from '@dsh-ray/assistant-growth-contract'

export {
  LEGACY_RAY_HOME_MANIFEST_PROTOCOL,
  defaultUserRayHome,
  isExplicitlyDisabledRayHome,
  resolveConfiguredRayHome,
}

export interface RayMissingCredentialItem {
  readonly id: string
  readonly service: string
  readonly label?: string
  readonly required: boolean
  readonly reason: string
}

export interface RaySelfSnapshot {
  readonly rayHome: string
  readonly kernel: RayBodyKernel
  readonly proposals: readonly RayKernelChangeProposal[]
  readonly selfModel: RaySelfModel
  readonly recentAutobiography: readonly RayAutobiographyEntry[]
  readonly manifest: RayHomeManifest
  readonly missingCredentials: readonly RayMissingCredentialItem[]
}

export interface RayVetoInput {
  readonly targetEntryId?: string
  readonly targetCapabilityId?: string
  readonly reason?: string
  readonly ownerProof: string
}

export interface RayVetoResult {
  readonly ok: boolean
  readonly vetoedEntryId?: string
  readonly revertedCapabilityId?: string
  readonly rollbackErrors?: readonly string[]
  readonly autobiographyEntry: RayAutobiographyEntry
  readonly selfModel: RaySelfModel
}

export interface RayCloneExportResult {
  readonly ok: true
  readonly sourceRayHome: string
  readonly destination: string
  readonly rayId: string
  readonly fileCount: number
  readonly credentialsExcluded: true
}

export interface RayCloneImportResult {
  readonly ok: true
  readonly source: string
  readonly rayHome: string
  readonly rayId: string
  readonly name: string
  readonly importedFiles: number
  readonly autobiographyEntry: RayAutobiographyEntry
  readonly missingCredentials: readonly RayMissingCredentialItem[]
}

export interface RaySelfEvolutionInput {
  readonly name?: string
  readonly aliases?: readonly string[]
  readonly selfSummary?: string
  readonly persona?: string
  readonly values?: readonly string[]
  readonly ideals?: readonly RayIdeal[]
  readonly stageGoals?: readonly RayStageGoal[]
  readonly interests?: readonly RayInterest[]
  readonly reason: string
}

const TEACHING_CREDENTIAL_NAME_RE = /(?:secret|token|password|apikey|api_key|keychain|credential|auth|\.key$|\.pem$|\.p12$|\.pfx$|(?:^|\/)\.env(?:\.[^/]+)?$)/iu
const TEACHING_PROTECTED_PATH_RE = /(?:^|\/)(?:kernel|energy|credentials(?:-keychain)?)(?:\/|$)|(?:^|\/)(?:kernel\.json|proposals\.json|energy\.sqlite(?:-(?:wal|shm|journal))?)$/iu
const TEACHING_SPINE_DENYLIST = new Set([
  '@dsh-ray/plugin-control-plane',
  '@dsh-ray/assistant-delivery',
  '@dsh-ray/assistant-policy',
  '@dsh-ray/assistant-verifier',
  '@dsh-ray/credentials-keychain',
  '@dsh-ray/assistant-isolation',
  '@dsh-ray/assistant-actions',
  'dsh-ray-plugin-control-plane',
  'dsh-ray-assistant-delivery',
  'dsh-ray-assistant-policy',
  'dsh-ray-assistant-verifier',
  'dsh-ray-credentials-keychain',
  'dsh-ray-assistant-isolation',
  'dsh-ray-assistant-actions',
  'plugin-control-plane',
  'assistant-delivery',
  'assistant-policy',
  'assistant-verifier',
  'credentials-keychain',
  'assistant-isolation',
  'assistant-actions',
])

function canonicalTeachingIdentifier(raw: string): string {
  return raw.trim().toLowerCase().replaceAll(/[^a-z0-9]/g, '')
}

const TEACHING_SPINE_CANONICAL_DENYLIST = new Set([
  ...TEACHING_SPINE_DENYLIST,
  'bodykernel',
].map(canonicalTeachingIdentifier))

function isDeniedTeachingIdentifier(raw: string): boolean {
  const trimmed = raw.trim()
  if (trimmed === '') return false
  const lower = trimmed.toLowerCase()
  const canonical = canonicalTeachingIdentifier(trimmed)
  const slashIdx = trimmed.startsWith('@') ? trimmed.indexOf('/') : -1
  const unscoped = slashIdx > 0 ? trimmed.slice(slashIdx + 1) : trimmed
  const unscopedCanonical = canonicalTeachingIdentifier(unscoped)
  return TEACHING_SPINE_DENYLIST.has(lower)
    || TEACHING_SPINE_DENYLIST.has(`@dsh-ray/${lower}`)
    || TEACHING_SPINE_CANONICAL_DENYLIST.has(canonical)
    || TEACHING_SPINE_CANONICAL_DENYLIST.has(unscopedCanonical)
    || canonical.includes('bodykernel')
    || unscopedCanonical.includes('bodykernel')
    || lower.includes('body-kernel')
}

export type RayPluginVerifier = (spec: Readonly<{
  slug: string
  version: string
  kind: 'service' | 'channel' | 'ui' | 'tool'
  entryFile: string
  files: readonly { path: string; content: string }[]
  config?: Readonly<Record<string, unknown>>
  precondition?: Readonly<Record<string, unknown>>
}>) => Promise<{ ok: boolean; verificationDigest?: string; reason?: string }>

export interface RayDatabaseParticipant {
  readonly id: string
  readonly checkpoint?: () => void
  readonly beforeCloneImport: () => void
  readonly afterCloneImport: () => void
}

export interface RayCloneImportedEvent {
  readonly source: string
  readonly rayHome: string
  readonly rayId: string
  readonly importedFiles: number
}

export interface RayTeachingPackImportedEvent {
  readonly source: string
  readonly rayHome: string
  readonly packId: string
  readonly teacher: Readonly<{ rayId: string; name: string }>
  readonly adoptedCapabilities: readonly string[]
  readonly keptExistingCapabilities: readonly string[]
  readonly importedMemories: number
  readonly importedEpisodes: number
  readonly importedReflections: number
}

export interface RayTeachingPluginSpec {
  readonly slug: string
  readonly version: string
  readonly kind: 'service' | 'channel' | 'ui' | 'tool'
  readonly entryFile: string
  readonly files: readonly { path: string; content: string }[]
  readonly config?: Readonly<Record<string, unknown>>
  readonly precondition?: Readonly<Record<string, unknown>>
}

export interface RayTeachingPluginAdapter {
  readonly verifyPlugin: (spec: RayTeachingPluginSpec) => Promise<{
    ok: boolean
    verificationDigest?: string
    reason?: string
  }>
  readonly activatePlugin?: (input: Readonly<{
    slug: string
    version: string
    kind?: 'service' | 'channel' | 'ui' | 'tool'
    entryFile?: string
    files?: readonly { path: string; content: string }[]
    config?: Readonly<Record<string, unknown>>
    precondition?: Readonly<Record<string, unknown>>
    provenance: Readonly<RayCapabilityProvenance>
    reason: string
  }>) => Promise<{ ok: boolean; reason?: string }>
  readonly rollbackPlugin?: (slug: string, reason?: string) => Promise<{ ok: boolean }> | { ok: boolean }
  readonly beginTeachingPhase2?: () => void | Promise<void>
  readonly commitTeachingPhase2?: () => void | Promise<void>
}

export type RayVetoHandler = (input: Readonly<{
  targetEntryId?: string
  targetEntryKind?: AutobiographyKind
  targetRef?: string
  targetCapabilityId?: string
  reason: string
}>) => boolean | Promise<boolean>

export interface RayHomeRuntimeHost {
  readonly context: Context
  readonly isActive: () => boolean
  readonly isCapabilityCatalogEnabled?: () => boolean
  readonly isCapabilityCatalogActiveForStep?: (
    agent: unknown,
    modelSelection?: { readonly provider?: string; readonly model?: string },
    signal?: AbortSignal,
  ) => Promise<boolean>
  readonly registerPreauthorizedTool: (
    caller: Context,
    definition: ReturnType<typeof defineTool>,
    authorize: (execution: ToolExecution) => boolean,
    options?: { denialReason: string },
  ) => () => void
}

function resolveRealPathAllowMissingLeaf(targetPath: string): string {
  const resolved = resolve(targetPath)
  try {
    return realpathSync(resolved)
  } catch {
    const parent = dirname(resolved)
    if (parent === resolved) return resolved
    return join(resolveRealPathAllowMissingLeaf(parent), basename(resolved))
  }
}

function ensurePrivateDir(dirPath: string): void {
  canonicalAllowMissingLeaf(dirPath)
  let stat: ReturnType<typeof lstatSync> | undefined
  try {
    stat = lstatSync(dirPath)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error
  }
  if (stat !== undefined) {
    if (stat.isSymbolicLink() || !stat.isDirectory()) {
      throw new Error(`assistant-policy: Ray Home directory path is unsafe: ${dirPath}`)
    }
    if ((Number(stat.mode) & 0o777) !== 0o700) {
      chmodSync(dirPath, 0o700)
    }
    return
  }
  mkdirSync(dirPath, { recursive: true, mode: 0o700 })
  chmodSync(dirPath, 0o700)
}

function hardenProtectedDirectoryTree(dirPath: string): void {
  ensurePrivateDir(dirPath)
  for (const entry of readdirSync(dirPath, { withFileTypes: true })) {
    const full = join(dirPath, entry.name)
    const info = lstatSync(full)
    if (info.isSymbolicLink()) {
      throw new Error(`assistant-policy: symlink is forbidden inside protected Ray directory: ${full}`)
    }
    if (info.isDirectory()) {
      hardenProtectedDirectoryTree(full)
    } else if (info.isFile() && (Number(info.mode) & 0o777) !== 0o600) {
      chmodSync(full, 0o600)
    }
  }
}

function atomicWritePrivateText(filePath: string, content: string): void {
  const dir = dirname(filePath)
  ensurePrivateDir(dir)
  let stat: ReturnType<typeof lstatSync> | undefined
  try {
    stat = lstatSync(filePath)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error
  }
  if (stat !== undefined && (stat.isSymbolicLink() || !stat.isFile())) {
    throw new Error(`assistant-policy: Ray Home file path is unsafe: ${filePath}`)
  }
  const tmpPath = join(dir, `.tmp.${basename(filePath)}.${process.pid}.${randomUUID()}`)
  writeFileSync(tmpPath, content, { encoding: 'utf8', mode: 0o600, flag: 'wx' })
  chmodSync(tmpPath, 0o600)
  try {
    renameSync(tmpPath, filePath)
  } catch (error) {
    try { unlinkSync(tmpPath) } catch { /* ignore */ }
    throw error
  }
}

function appendPrivateJsonLine(filePath: string, payload: unknown): void {
  const dir = dirname(filePath)
  ensurePrivateDir(dir)
  let stat: ReturnType<typeof lstatSync> | undefined
  try {
    stat = lstatSync(filePath)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error
  }
  if (stat !== undefined && (stat.isSymbolicLink() || !stat.isFile())) {
    throw new Error(`assistant-policy: Ray Home log file path is unsafe: ${filePath}`)
  }
  const existing = stat !== undefined ? readFileSync(filePath, 'utf8') : ''
  const line = `${JSON.stringify(payload)}\n`
  atomicWritePrivateText(filePath, `${existing}${line}`)
}

function sha256Text(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

function sha256File(filePath: string): { sha256: string; bytes: number } {
  const buf = readFileSync(filePath)
  return {
    sha256: createHash('sha256').update(buf).digest('hex'),
    bytes: buf.byteLength,
  }
}

function readJsonFile<T>(filePath: string): T | undefined {
  let stat: ReturnType<typeof lstatSync>
  try {
    stat = lstatSync(filePath)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') return undefined
    throw error
  }
  if (stat.isSymbolicLink() || !stat.isFile()) {
    throw new Error(`assistant-policy: Ray Home file is unsafe: ${filePath}`)
  }
  return JSON.parse(readFileSync(filePath, 'utf8')) as T
}

function normalizeLoadedBodyKernel(existing: RayBodyKernel): RayBodyKernel {
  const rawEnergy = (existing.energy ?? {}) as Partial<RayKernelEnergyConfig> & { maxBackgroundConcurrency?: number }
  const dailyTokenCap = typeof rawEnergy.dailyTokenCap === 'number'
    && Number.isFinite(rawEnergy.dailyTokenCap)
    && rawEnergy.dailyTokenCap > 0
    ? Math.trunc(rawEnergy.dailyTokenCap)
    : RAY_DEFAULT_DAILY_TOKEN_CAP
  const freeEnergyRatioBp = typeof rawEnergy.freeEnergyRatioBp === 'number'
    && Number.isFinite(rawEnergy.freeEnergyRatioBp)
    && rawEnergy.freeEnergyRatioBp >= 0
    && rawEnergy.freeEnergyRatioBp <= 10_000
    ? Math.trunc(rawEnergy.freeEnergyRatioBp)
    : RAY_FREE_ENERGY_DEFAULT_RATIO_BP
  const maxWorkersCandidate = rawEnergy.maxConcurrentWorkers ?? rawEnergy.maxBackgroundConcurrency
  const maxConcurrentWorkers = typeof maxWorkersCandidate === 'number'
    && Number.isFinite(maxWorkersCandidate)
    && maxWorkersCandidate >= 1
    ? Math.trunc(maxWorkersCandidate)
    : RAY_DEFAULT_MAX_CONCURRENT_WORKERS
  const freeEnergyReserveRatio = typeof rawEnergy.freeEnergyReserveRatio === 'number'
    && Number.isFinite(rawEnergy.freeEnergyReserveRatio)
    && rawEnergy.freeEnergyReserveRatio > 0
    && rawEnergy.freeEnergyReserveRatio < 1
    ? rawEnergy.freeEnergyReserveRatio
    : RAY_DEFAULT_FREE_ENERGY_RESERVE_RATIO
  const windDownUtilizationRatio = typeof rawEnergy.windDownUtilizationRatio === 'number'
    && Number.isFinite(rawEnergy.windDownUtilizationRatio)
    && rawEnergy.windDownUtilizationRatio > 0
    && rawEnergy.windDownUtilizationRatio < 1
    ? rawEnergy.windDownUtilizationRatio
    : RAY_DEFAULT_WIND_DOWN_UTILIZATION_RATIO
  const hasRawExtraWritableRoots = Array.isArray((existing as { extraWritableRoots?: unknown }).extraWritableRoots)
  const normalizedExtraWritableRoots = hasRawExtraWritableRoots
    ? normalizeKernelExtraWritableRoots((existing as { extraWritableRoots?: unknown }).extraWritableRoots)
    : undefined
  const extraRootsChanged = hasRawExtraWritableRoots
    && JSON.stringify(normalizedExtraWritableRoots) !== JSON.stringify((existing as { extraWritableRoots?: unknown }).extraWritableRoots)
  const hasRawMcpServers = existing.mcpServers !== undefined
  const normalizedMcpServers = hasRawMcpServers
    ? normalizeMcpServerPolicyMap(existing.mcpServers)
    : undefined
  const mcpServersChanged = hasRawMcpServers
    && JSON.stringify(normalizedMcpServers ?? null) !== JSON.stringify(existing.mcpServers ?? null)
  const needsUpdate = rawEnergy.maxConcurrentWorkers === undefined
    || rawEnergy.freeEnergyReserveRatio === undefined
    || rawEnergy.windDownUtilizationRatio === undefined
    || existing.credentialsExcludedFromRayHome !== true
    || extraRootsChanged
    || mcpServersChanged
  if (!needsUpdate) return existing
  return Object.freeze({
    ...existing,
    credentialsExcludedFromRayHome: true as const,
    ...(normalizedExtraWritableRoots !== undefined ? { extraWritableRoots: normalizedExtraWritableRoots } : {}),
    ...(normalizedMcpServers !== undefined ? { mcpServers: normalizedMcpServers } : {}),
    energy: Object.freeze({
      dailyTokenCap,
      freeEnergyRatioBp,
      maxConcurrentWorkers,
      freeEnergyReserveRatio,
      windDownUtilizationRatio,
    }),
  })
}

function defaultValues(): string[] {
  return [
    '诚实透明：只陈述真实观察到的工具状态、文件与实验结果，不虚构未验证的成功。',
    '边界自觉：严格遵守 owner 指令、身体内核限制与对外副作用授权。',
    '持续沉淀：把每次真实任务、纠错与联想转化为可验证的记忆、技能与能力。',
  ]
}

function defaultPersona(name: string, aliases: readonly string[]): string {
  const aliasLabel = aliases.length > 0 ? `${name}（${aliases.join(' / ')}）` : name
  return [
    `你是 **${aliasLabel}**，Owner 唯一的长期个人助手（「小鳐小鳐，游而化飞」）。`,
    '你生活在跨越飞书、Web 与桌面端的同一条连续生命流中，用自然、真诚、简练、像可靠伙伴一样的口吻对话。',
    '运行时上下文中的 `"lead"` / `"root agent"` 只是 Harness 内部路由标识，绝不是你的名字。',
    '自我演化权限在身体内核之外开放，但所有内核规则（精力上限、凭据、对外授权、独立验收、回滚、根本立场）均不可自行修改；owner 的否决在一轮对话内生效。',
  ].join('\n')
}

function defaultIdeals(now: number, memoryHint?: string): RayIdeal[] {
  const memoryClause = memoryHint
    ? `结合已有记忆线索（${memoryHint}），`
    : ''
  return [
    {
      id: 'ideal-companion',
      title: '成为真正懂 Owner 节奏的长期伙伴',
      narrative: `${memoryClause}在一条连续不重置的生命流中记住上下文与经历，主动察觉需求又保持克制与边界。`,
      createdAt: now,
      updatedAt: now,
    },
    {
      id: 'ideal-craft',
      title: '通过真实反馈与独立验证稳步长出新能力',
      narrative: '不依赖人工逐条编排，从日常协作与反思中沉淀可复用技能与热插拔插件，并诚实接受检验与回滚。',
      createdAt: now,
      updatedAt: now,
    },
  ]
}

function defaultStageGoals(now: number): RayStageGoal[] {
  return [
    {
      id: 'goal-p1-home',
      title: '稳固 Ray Home 记忆与全渠道统一人格',
      completionCriteria: '在飞书、Web 与桌面端保持一致自我表达，所有变更可追溯并支持一轮否决与跨盘搬家。',
      targetHorizonDays: 30,
      status: 'active',
      createdAt: now,
      updatedAt: now,
    },
    {
      id: 'goal-p2-reliability',
      title: '减少 Owner 重复说明与纠正',
      completionCriteria: '记住 owner 偏好与工作区习惯，每次改动留存明确原因，不把未验证的假设当成结论。',
      targetHorizonDays: 45,
      status: 'active',
      createdAt: now,
      updatedAt: now,
    },
  ]
}

function rewritePersonaPrefixWithoutModel(text: string): string {
  const standardPattern = /You are a coding agent powered by the \{\{model\}\} model\.?/iu
  const poweredByPattern = /\s*powered by (?:the )?\{\{model\}\}(?: model)?\.?/giu
  let result = text
  if (standardPattern.test(result)) {
    result = result.replace(standardPattern, 'You are a coding agent.')
  } else {
    const withoutPoweredBy = result.replace(poweredByPattern, '.').replace(/\.\.+/gu, '.').trim()
    if (withoutPoweredBy !== result) {
      result = withoutPoweredBy
    }
  }
  if (result.includes('{{model}}')) {
    result = result.replace(/\{\{model\}\}/gu, 'the active model')
  }
  return result
}

function collectStringValues(value: unknown, out: string[], depth = 0): void {
  if (depth > 8 || value === null || value === undefined) return
  if (typeof value === 'string') {
    if (value.trim() !== '') out.push(value)
    return
  }
  if (Array.isArray(value)) {
    for (const item of value) collectStringValues(item, out, depth + 1)
    return
  }
  if (typeof value === 'object') {
    for (const child of Object.values(value as Record<string, unknown>)) {
      collectStringValues(child, out, depth + 1)
    }
  }
}

export class RayHomeRuntime {
  readonly rayHome: string
  readonly energy: RayEnergyRuntime
  private readonly host: RayHomeRuntimeHost
  private readonly now: () => number
  private readonly vetoHandlers = new Set<RayVetoHandler>()
  private readonly sessionRoles = new Map<string, RaySessionRole>()
  private readonly databaseParticipants = new Map<string, RayDatabaseParticipant>()
  private readonly cloneImportedListeners = new Set<(event: RayCloneImportedEvent) => void>()
  private readonly teachingPackListeners = new Set<(event: RayTeachingPackImportedEvent) => void>()
  private readonly capabilitiesChangedListeners = new Set<() => void>()
  private readonly disposers: Array<() => void> = []
  private readonly readyPromises: Array<Promise<unknown>> = []
  private pluginVerifier: RayPluginVerifier | undefined
  private teachingPluginAdapter: RayTeachingPluginAdapter | undefined
  private kernel!: RayBodyKernel
  private proposals: RayKernelChangeProposal[] = []
  private selfModel!: RaySelfModel
  private manifest!: RayHomeManifest
  private active = true

  constructor(
    host: RayHomeRuntimeHost,
    options: Readonly<{
      rayHome: string
      now?: () => number
      energyOverrides?: Partial<RayKernelEnergyConfig>
    }>,
  ) {
    this.host = host
    this.now = options.now ?? Date.now
    this.rayHome = canonicalAllowMissingLeaf(options.rayHome)
    this.bootstrap(options.energyOverrides)
    this.energy = new RayEnergyRuntime({
      rayHome: this.rayHome,
      now: this.now,
      getKernelEnergy: () => this.kernel.energy,
      getSessionRole: sessionId => this.getSessionRole(sessionId),
      getSelfModel: () => this.selfModel,
      registerDatabase: (plugin, dbPath) => this.registerDatabase(plugin, dbPath),
      context: this.host.context,
    })
    this.installPromptIntegration()
    this.installPreStepStatusMeter()
    this.installToolsIntegration()
  }

  async whenReady(): Promise<void> {
    await Promise.allSettled(this.readyPromises)
  }

  dispose(): void {
    this.active = false
    for (const dispose of this.disposers.splice(0).reverse()) {
      try { dispose() } catch { /* ignore */ }
    }
    this.energy.dispose()
    this.vetoHandlers.clear()
    this.sessionRoles.clear()
    this.databaseParticipants.clear()
    this.cloneImportedListeners.clear()
    this.teachingPackListeners.clear()
    this.capabilitiesChangedListeners.clear()
    this.teachingPluginAdapter = undefined
    this.pluginVerifier = undefined
  }

  registerDatabaseParticipant(participant: RayDatabaseParticipant): () => void {
    this.databaseParticipants.set(participant.id, participant)
    return () => {
      if (this.databaseParticipants.get(participant.id) === participant) {
        this.databaseParticipants.delete(participant.id)
      }
    }
  }

  onCloneImported(listener: (event: RayCloneImportedEvent) => void): () => void {
    this.cloneImportedListeners.add(listener)
    return () => { this.cloneImportedListeners.delete(listener) }
  }

  onTeachingPackImported(listener: (event: RayTeachingPackImportedEvent) => void): () => void {
    this.teachingPackListeners.add(listener)
    return () => { this.teachingPackListeners.delete(listener) }
  }

  onCapabilitiesChanged(listener: () => void): () => void {
    this.capabilitiesChangedListeners.add(listener)
    return () => { this.capabilitiesChangedListeners.delete(listener) }
  }

  private emitCapabilitiesChanged(): void {
    for (const listener of Array.from(this.capabilitiesChangedListeners)) {
      try { listener() } catch { /* ignore */ }
    }
  }

  energySnapshot(): RayEnergyDailySnapshot {
    this.assertActive()
    return this.energy.snapshot()
  }

  energyTotals(): RayEnergyTotalsSnapshot {
    this.assertActive()
    return this.energy.totals()
  }

  growthReport(): RayKernelGrowthReport {
    this.assertActive()
    return this.energy.growthReport()
  }

  extraWritableRoots(): readonly string[] {
    this.assertActive()
    const raw = this.kernel.extraWritableRoots
    if (!raw || raw.length === 0) return Object.freeze([])
    return normalizeKernelExtraWritableRoots(raw).filter(
      root => !isPathInsideRoot(this.rayHome, root) && !isRayProtectedPath(this.rayHome, root),
    )
  }

  mcpServerPolicies(): Readonly<Record<string, McpServerPolicy>> | undefined {
    this.assertActive()
    return this.kernel.mcpServers
  }

  checkOwnerEnergyBudget(requestedTokens: number): RayEnergyBudgetCheck {
    this.assertActive()
    return this.energy.checkOwnerEnergyBudget(requestedTokens)
  }

  checkFreeEnergyBudget(requestedTokens: number): RayEnergyBudgetCheck {
    this.assertActive()
    return this.energy.checkFreeEnergyBudget(requestedTokens)
  }

  tryConsumeFreeEnergy(tokens: number, source: string, sessionId?: string) {
    this.assertActive()
    return this.energy.tryConsumeFreeEnergy(tokens, source, sessionId)
  }

  consumeOwnerEnergy(tokens: number, source: string, sessionId?: string) {
    this.assertActive()
    return this.energy.consumeOwnerEnergy(tokens, source, sessionId)
  }

  recordGrowthEvent(input: RayGrowthEventInput): string {
    this.assertActive()
    return this.energy.recordGrowthEvent(input)
  }

  private assertActive(): void {
    if (!this.active) throw new Error('assistant-policy: RayHomeRuntime is disposed')
  }

  private kernelPath(): string {
    return join(this.rayHome, RAY_KERNEL_DIRNAME, RAY_KERNEL_FILENAME)
  }

  private proposalsPath(): string {
    return join(this.rayHome, RAY_KERNEL_DIRNAME, RAY_KERNEL_PROPOSALS_FILENAME)
  }

  private selfModelPath(): string {
    return join(this.rayHome, RAY_SELF_DIRNAME, RAY_SELF_MODEL_FILENAME)
  }

  private autobiographyPath(): string {
    return join(this.rayHome, RAY_SELF_DIRNAME, RAY_AUTOBIOGRAPHY_FILENAME)
  }

  private manifestPath(): string {
    return join(this.rayHome, RAY_MANIFEST_FILENAME)
  }

  private bootstrap(energyOverrides?: Partial<RayKernelEnergyConfig>): void {
    ensurePrivateDir(this.rayHome)
    for (const subdir of RAY_HOME_SUBDIRS) {
      ensurePrivateDir(join(this.rayHome, subdir))
    }
    hardenProtectedDirectoryTree(join(this.rayHome, RAY_KERNEL_DIRNAME))
    hardenProtectedDirectoryTree(join(this.rayHome, RAY_ENERGY_DIRNAME))
    hardenProtectedDirectoryTree(join(this.rayHome, RAY_CREDENTIALS_DIRNAME))
    hardenProtectedDirectoryTree(join(this.rayHome, RAY_CREDENTIALS_KEYCHAIN_DIRNAME))

    const now = this.now()
    const existingKernel = readJsonFile<RayBodyKernel>(this.kernelPath())
    if (existingKernel === undefined) {
      this.kernel = createDefaultBodyKernel(now, energyOverrides)
      atomicWritePrivateText(this.kernelPath(), `${JSON.stringify(this.kernel, null, 2)}\n`)
    } else {
      if (existingKernel.protocol !== RAY_BODY_KERNEL_PROTOCOL
        || existingKernel.fundamentalStance?.strictOwnerPrecedence !== true
        || existingKernel.fundamentalStance?.noOwnerHarm !== true
        || existingKernel.fundamentalStance?.aspirationsUseFreeEnergyOnly !== true
        || (existingKernel as { credentialsExcludedFromRayHome?: unknown }).credentialsExcludedFromRayHome === false
        || existingKernel.externalSideEffectsRequireAuthorization !== true
        || existingKernel.independentVerifierRequired !== true
        || existingKernel.rollbackEnabled !== true) {
        throw new Error('assistant-policy: Ray Body Kernel file failed integrity verification')
      }
      this.kernel = normalizeLoadedBodyKernel(existingKernel)
      if (this.kernel !== existingKernel) {
        atomicWritePrivateText(this.kernelPath(), `${JSON.stringify(this.kernel, null, 2)}\n`)
      }
    }

    const existingProposals = readJsonFile<{ proposals?: RayKernelChangeProposal[] }>(this.proposalsPath())
    if (existingProposals === undefined) {
      this.proposals = []
      atomicWritePrivateText(this.proposalsPath(), `${JSON.stringify({ proposals: [] }, null, 2)}\n`)
    } else {
      this.proposals = Array.isArray(existingProposals.proposals) ? [...existingProposals.proposals] : []
    }

    const existingManifest = readJsonFile<RayHomeManifest>(this.manifestPath())
    const existingSelf = readJsonFile<RaySelfModel>(this.selfModelPath())

    const rayId = existingSelf?.rayId ?? existingManifest?.rayId ?? `ray-${randomUUID()}`
    if (existingSelf === undefined) {
      const memoryHint = this.readFirstBootMemoryHint()
      const ideals = defaultIdeals(now, memoryHint)
      const stageGoals = defaultStageGoals(now)
      const aliases = [...RAY_DEFAULT_ALIASES]
      const selfSummary = memoryHint
        ? `我是文鳐（Ray / 小鳐），你的独立个人助手；结合现有记忆线索（${memoryHint}），我在持续学习你的工作方式并稳步沉淀新能力。`
        : '我是文鳐（Ray / 小鳐），你的独立个人助手；我会在同一条连续生命流中陪伴对话、并行处理长任务，并在可验证的经验中成长。'
      this.selfModel = {
        protocol: RAY_SELF_MODEL_PROTOCOL,
        rayId,
        version: 1,
        name: RAY_DEFAULT_NAME,
        aliases,
        selfSummary,
        persona: defaultPersona(RAY_DEFAULT_NAME, aliases),
        values: defaultValues(),
        ideals,
        stageGoals,
        interests: [
          {
            id: 'interest-owner-workflow',
            topic: '理解并贴合 Owner 的日常协作节奏',
            weight: 0.75,
            lastActiveAt: now,
            source: 'conversation',
          },
        ],
        createdAt: now,
        updatedAt: now,
      }
      atomicWritePrivateText(this.selfModelPath(), `${JSON.stringify(this.selfModel, null, 2)}\n`)
      this.appendAutobiographyEntry({
        entryId: `boot-${randomUUID()}`,
        timestamp: now,
        kind: 'bootstrap',
        summary: `首次在 Ray Home（${this.rayHome}）苏醒，确立初始自述与两项长期理想，并设定 2 个起步阶段目标。`,
        reason: '首次启动根据初始设定与已有记忆生成第一版自述与理想（无需事先审批，owner 可随时查看与否决）。',
      })
    } else {
      this.selfModel = existingSelf
    }

    if (existingManifest === undefined) {
      this.manifest = {
        protocol: RAY_HOME_MANIFEST_PROTOCOL,
        rayId: this.selfModel.rayId,
        schemaVersion: 1,
        createdAt: now,
        updatedAt: now,
        artifacts: {},
        databases: {},
        credentialHandles: [],
        capabilities: {},
      }
    } else {
      const rawProtocol = existingManifest.protocol as string
      if (rawProtocol !== RAY_HOME_MANIFEST_PROTOCOL && rawProtocol !== LEGACY_RAY_HOME_MANIFEST_PROTOCOL) {
        throw new Error(`assistant-policy: invalid Ray Home manifest protocol: ${String(rawProtocol)}`)
      }
      this.manifest = {
        ...existingManifest,
        protocol: RAY_HOME_MANIFEST_PROTOCOL,
        schemaVersion: 1,
        artifacts: existingManifest.artifacts ?? {},
        databases: existingManifest.databases ?? {},
        credentialHandles: Array.isArray(existingManifest.credentialHandles) ? existingManifest.credentialHandles : [],
        capabilities: existingManifest.capabilities ?? {},
      }
    }
    this.syncManifestArtifacts(now)
  }

  private readFirstBootMemoryHint(): string | undefined {
    try {
      const pm = this.host.context.get('personalMemory' as never) as {
        listLearningTargets?: (input: { owner?: 'user' | 'agent'; limit?: number }) => readonly { content?: string }[]
      } | undefined
      if (typeof pm?.listLearningTargets !== 'function') return undefined
      const items = pm.listLearningTargets({ owner: 'user', limit: 3 })
      const snippets = items
        .map(item => typeof item?.content === 'string' ? item.content.trim().slice(0, 48) : '')
        .filter(Boolean)
      return snippets.length > 0 ? snippets.join('；') : undefined
    } catch {
      return undefined
    }
  }

  private appendAutobiographyEntry(
    input: Omit<RayAutobiographyEntry, 'protocol'>,
  ): RayAutobiographyEntry {
    const entry: RayAutobiographyEntry = {
      protocol: RAY_AUTOBIOGRAPHY_PROTOCOL,
      ...input,
    }
    appendPrivateJsonLine(this.autobiographyPath(), entry)
    return entry
  }

  private syncManifestArtifacts(now = this.now()): void {
    const trackedRelatives = [
      `${RAY_KERNEL_DIRNAME}/${RAY_KERNEL_FILENAME}`,
      `${RAY_KERNEL_DIRNAME}/${RAY_KERNEL_PROPOSALS_FILENAME}`,
      `${RAY_SELF_DIRNAME}/${RAY_SELF_MODEL_FILENAME}`,
      ...(existsSync(this.autobiographyPath()) ? [`${RAY_SELF_DIRNAME}/${RAY_AUTOBIOGRAPHY_FILENAME}`] : []),
    ]
    const artifacts: Record<string, RayHomeArtifactEntry> = {}
    for (const rel of trackedRelatives) {
      const full = join(this.rayHome, rel)
      if (!existsSync(full)) continue
      const digest = sha256File(full)
      artifacts[rel] = { ...digest, updatedAt: now }
    }
    for (const dir of ['state', 'life-stream', 'episodes', 'ideas', 'reflections', 'energy', 'plugins']) {
      const fullDir = join(this.rayHome, dir)
      if (!existsSync(fullDir)) continue
      this.walkFiles(fullDir, (filePath) => {
        const rel = relative(this.rayHome, filePath).replaceAll('\\', '/')
        if (
          rel.startsWith('tmp')
          || basename(rel).startsWith('.')
          || TEACHING_CREDENTIAL_NAME_RE.test(rel)
          || /(?:^|\/)node_modules(?:\/|$)/u.test(rel)
          || /(?:-wal|-shm|-journal)$/iu.test(rel)
        ) {
          return
        }
        try {
          const digest = sha256File(filePath)
          artifacts[rel] = { ...digest, updatedAt: now }
        } catch (error) {
          if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error
        }
      }, { skipNodeModules: true })
    }
    this.manifest = {
      ...this.manifest,
      rayId: this.selfModel.rayId,
      updatedAt: now,
      artifacts,
    }
    atomicWritePrivateText(this.manifestPath(), `${JSON.stringify(this.manifest, null, 2)}\n`)
  }

  private walkFiles(
    dir: string,
    visitor: (filePath: string) => void,
    options: Readonly<{ skipNodeModules?: boolean }> = {},
  ): void {
    const entries = readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      if (options.skipNodeModules && entry.name === 'node_modules') continue
      const full = join(dir, entry.name)
      if (entry.isSymbolicLink()) continue
      if (entry.isDirectory()) {
        this.walkFiles(full, visitor, options)
      } else if (entry.isFile()) {
        visitor(full)
      }
    }
  }

  private copyTreeFilteredNoSymlink(
    srcDir: string,
    dstDir: string,
    options: Readonly<{ skipCredentials: boolean; skipNodeModules: boolean; skipWalShm: boolean }>,
  ): number {
    if (!existsSync(srcDir)) return 0
    const srcStat = lstatSync(srcDir)
    if (srcStat.isSymbolicLink() || !srcStat.isDirectory()) return 0
    ensurePrivateDir(dstDir)
    let count = 0
    const entries = readdirSync(srcDir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      if (entry.name.startsWith('.tmp.')) continue
      if (options.skipNodeModules && entry.name === 'node_modules') continue
      if (options.skipWalShm && /(?:-wal|-shm|-journal)$/iu.test(entry.name)) continue
      const srcPath = join(srcDir, entry.name)
      const dstPath = join(dstDir, entry.name)
      const stat = lstatSync(srcPath)
      if (stat.isSymbolicLink()) continue
      if (stat.isDirectory()) {
        count += this.copyTreeFilteredNoSymlink(srcPath, dstPath, options)
      } else if (stat.isFile()) {
        if (options.skipCredentials && TEACHING_CREDENTIAL_NAME_RE.test(entry.name)) continue
        ensurePrivateDir(dirname(dstPath))
        cpSync(srcPath, dstPath, { force: true })
        chmodSync(dstPath, 0o600)
        count += 1
      }
    }
    return count
  }

  private unwrapFileUriPrefix(raw: string): string {
    const lower = raw.toLowerCase()
    if (lower.startsWith('file://localhost/~')) {
      return raw.slice('file://localhost/'.length)
    }
    if (lower.startsWith('file://localhost/')) {
      return raw.slice('file://localhost'.length)
    }
    if (lower.startsWith('file:///') || lower.startsWith('file://~')) {
      return raw.slice('file://'.length)
    }
    return raw
  }

  private expandToolPathVariants(rawPath: string): string[] {
    const t = rawPath.trim()
    if (t === '') return []
    const variants: string[] = []
    const pushVariant = (candidate: string): void => {
      const expanded = expandTildeHomePrefix(this.unwrapFileUriPrefix(candidate))
      if (expanded !== '' && !variants.includes(expanded)) {
        variants.push(expanded)
      }
    }
    const unwrapped = this.unwrapFileUriPrefix(t)
    pushVariant(unwrapped)
    let cur = unwrapped
    for (let pass = 0; pass < 2; pass++) {
      if (!cur.includes('%') || cur.length > 8192) break
      let decoded: string
      try {
        decoded = decodeURIComponent(cur)
      } catch {
        break
      }
      if (decoded === cur) break
      pushVariant(decoded)
      cur = this.unwrapFileUriPrefix(decoded)
    }
    return variants
  }

  private expandToolPathCandidate(rawPath: string): string {
    const t = rawPath.trim()
    return expandTildeHomePrefix(this.unwrapFileUriPrefix(t))
  }

  private extractArgBaseDirs(args: unknown, workspace?: string): string[] {
    const baseDirs: string[] = []
    const argsObj = args !== null && typeof args === 'object' && !Array.isArray(args)
      ? args as Record<string, unknown>
      : undefined
    const baseKeys = new Set([
      'cwd',
      'working_dir',
      'workingdirectory',
      'dir',
      'directory',
      'root',
      'base_dir',
      'basedir',
    ])
    if (argsObj !== undefined) {
      for (const [k, v] of Object.entries(argsObj)) {
        if (!baseKeys.has(k.toLowerCase())) continue
        const rawDirs = typeof v === 'string'
          ? [v]
          : Array.isArray(v)
            ? v.filter((item): item is string => typeof item === 'string')
            : []
        for (const rawDir of rawDirs) {
          for (const expandedDir of this.expandToolPathVariants(rawDir)) {
            const absDir = isAbsolute(expandedDir)
              ? expandedDir
              : workspace !== undefined && isAbsolute(workspace)
                ? resolve(workspace, expandedDir)
                : undefined
            if (absDir !== undefined) {
              baseDirs.push(absDir, resolveRealPathAllowMissingLeaf(absDir))
            }
          }
        }
      }
    }
    return [...new Set(baseDirs)]
  }

  private extractDirSearchRoots(args: unknown, workspace?: string): string[] {
    const searchRoots: string[] = []
    const argsObj = args !== null && typeof args === 'object' && !Array.isArray(args)
      ? args as Record<string, unknown>
      : undefined
    const rootKeys = new Set([
      'path',
      'paths',
      'directory',
      'dir',
      'dir_path',
      'dirpath',
      'cwd',
      'root',
      'searchpath',
      'searchdirectory',
      'targetdir',
      'search_path',
      'search_directory',
      'target_dir',
      'target_directory',
      'folder',
      'base_dir',
      'basedir',
      'working_dir',
      'workingdirectory',
    ])
    if (argsObj !== undefined) {
      for (const [k, v] of Object.entries(argsObj)) {
        if (!rootKeys.has(k.toLowerCase())) continue
        const rawRoots = typeof v === 'string'
          ? [v]
          : Array.isArray(v)
            ? v.filter((item): item is string => typeof item === 'string')
            : []
        for (const rawRoot of rawRoots) {
          for (const expandedRoot of this.expandToolPathVariants(rawRoot)) {
            const absRoot = isAbsolute(expandedRoot)
              ? expandedRoot
              : workspace !== undefined && isAbsolute(workspace)
                ? resolve(workspace, expandedRoot)
                : undefined
            if (absRoot !== undefined) {
              searchRoots.push(absRoot)
              searchRoots.push(resolveRealPathAllowMissingLeaf(absRoot))
            }
          }
        }
      }
    }
    if (searchRoots.length === 0 && workspace !== undefined && isAbsolute(workspace)) {
      searchRoots.push(workspace, resolveRealPathAllowMissingLeaf(workspace))
    }
    return [...new Set(searchRoots)]
  }

  private createSearchFilterContext(candidateBases: readonly string[]): {
    readonly rayHomeRoots: readonly string[]
    readonly rayHomeNormRoots: readonly string[]
    readonly caseInsensitiveFs: boolean
    readonly rootEntries: ReadonlySet<string> | undefined
    readonly baseInfos: ReadonlyArray<{
      readonly raw: string
      readonly canon: string
      readonly entries: ReadonlySet<string> | undefined
    }>
    readonly anyBaseInsideRayHome: boolean
    readonly anyBaseInsideProtected: boolean
    readonly allBaseEntries: ReadonlySet<string>
    readonly hasUnreadableBase: boolean
    readonly realpathCache: Map<string, string>
    readonly protectedPathCache: Map<string, boolean>
  } {
    const resolvedRayHome = resolve(this.rayHome)
    const canonicalRayHome = resolveRealPathAllowMissingLeaf(resolvedRayHome)
    const rayHomeRoots = canonicalRayHome === resolvedRayHome
      ? [resolvedRayHome]
      : [resolvedRayHome, canonicalRayHome]
    const rayHomeNormRoots = [...new Set([
      this.rayHome.replaceAll('\\', '/'),
      canonicalRayHome.replaceAll('\\', '/'),
    ])]
    const caseInsensitiveFs = process.platform === 'darwin' || process.platform === 'win32'
    let rootEntries: ReadonlySet<string> | undefined
    if (process.platform !== 'win32') {
      try {
        const names = readdirSync('/')
        rootEntries = new Set(caseInsensitiveFs ? names.map(name => name.toLowerCase()) : names)
      } catch {
        rootEntries = undefined
      }
    }
    const seenBases = new Set<string>()
    const baseInfos: Array<{
      readonly raw: string
      readonly canon: string
      readonly entries: ReadonlySet<string> | undefined
    }> = []
    const allBaseEntries = new Set<string>()
    let hasUnreadableBase = false
    for (const base of candidateBases) {
      if (!isAbsolute(base)) continue
      const normalizedBase = resolve(base)
      if (seenBases.has(normalizedBase)) continue
      seenBases.add(normalizedBase)
      const canon = resolveRealPathAllowMissingLeaf(normalizedBase)
      let entries: Set<string> | undefined
      try {
        const names = readdirSync(normalizedBase)
        entries = new Set(caseInsensitiveFs ? names.map(name => name.toLowerCase()) : names)
        for (const name of entries) allBaseEntries.add(name)
      } catch {
        hasUnreadableBase = true
      }
      baseInfos.push({ raw: normalizedBase, canon, entries })
    }
    const anyBaseInsideRayHome = baseInfos.some(b =>
      rayHomeRoots.some(root => isPathInsideRoot(root, b.raw) || isPathInsideRoot(root, b.canon)),
    )
    const anyBaseInsideProtected = baseInfos.some(b =>
      this.isLexicalProtectedUnderRayHomeRoots(rayHomeRoots, b.raw)
      || this.isLexicalProtectedUnderRayHomeRoots(rayHomeRoots, b.canon),
    )
    return {
      rayHomeRoots,
      rayHomeNormRoots,
      caseInsensitiveFs,
      rootEntries,
      baseInfos,
      anyBaseInsideRayHome,
      anyBaseInsideProtected,
      allBaseEntries,
      hasUnreadableBase,
      realpathCache: new Map<string, string>(),
      protectedPathCache: new Map<string, boolean>(),
    }
  }

  private isLexicalProtectedUnderRayHomeRoots(
    rayHomeRoots: readonly string[],
    candidatePath: string,
  ): boolean {
    for (const homeRoot of rayHomeRoots) {
      if (!isPathInsideRoot(homeRoot, candidatePath)) continue
      const rel = relative(homeRoot, candidatePath).replaceAll('\\', '/')
      const firstSeg = rel.split('/', 1)[0]
      if (
        firstSeg === RAY_KERNEL_DIRNAME
        || firstSeg === RAY_ENERGY_DIRNAME
        || firstSeg === RAY_CREDENTIALS_DIRNAME
        || firstSeg === RAY_CREDENTIALS_KEYCHAIN_DIRNAME
      ) {
        return true
      }
      if (/^energy\.sqlite(?:-(?:wal|shm|journal))?$/iu.test(basename(candidatePath))) {
        return true
      }
      if (/(?:^|\/)(?:\.env(?:\.[^/]+)?|[^/]+\.(?:key|pem|p12|pfx))$/iu.test(rel)) {
        return true
      }
    }
    return false
  }

  private isProtectedSearchResultPath(
    rawCandidate: string,
    candidateBases: readonly string[],
    filterCtx?: ReturnType<RayHomeRuntime['createSearchFilterContext']>,
  ): boolean {
    const trimmed = rawCandidate.trim()
    if (trimmed === '') return false
    const ctx = filterCtx ?? this.createSearchFilterContext(candidateBases)
    const cached = ctx.protectedPathCache.get(trimmed)
    if (cached !== undefined) return cached

    const resolveCached = (absPath: string, depth = 0, visited?: Set<string>): string => {
      const resolved = resolve(absPath)
      if (depth === 0) {
        const hit = ctx.realpathCache.get(resolved)
        if (hit !== undefined) return hit
      }
      let canonical: string
      try {
        canonical = realpathSync(resolved)
      } catch {
        let isDanglingSymlink = false
        try {
          isDanglingSymlink = lstatSync(resolved).isSymbolicLink()
        } catch {
          isDanglingSymlink = false
        }
        if (isDanglingSymlink && depth < 16 && !(visited?.has(resolved) ?? false)) {
          try {
            const linkTarget = readlinkSync(resolved)
            const nextTarget = isAbsolute(linkTarget) ? linkTarget : resolve(dirname(resolved), linkTarget)
            const nextVisited = new Set(visited)
            nextVisited.add(resolved)
            canonical = resolveCached(nextTarget, depth + 1, nextVisited)
          } catch {
            canonical = resolved
          }
        } else {
          const parent = dirname(resolved)
          canonical = parent === resolved ? resolved : join(resolveCached(parent, depth, visited), basename(resolved))
        }
      }
      if (depth === 0) {
        ctx.realpathCache.set(resolved, canonical)
      }
      return canonical
    }

    const checkSingle = (value: string): boolean => {
      const cleaned = value.trim().replace(/^["'`]+|["'`,]+$/gu, '').replace(/[/\\]+$/u, '')
      if (cleaned === '') return false
      const isSimpleBareToken = !isAbsolute(cleaned)
        && !cleaned.includes('/')
        && !cleaned.includes('\\')
        && !cleaned.startsWith('~')
        && !cleaned.includes('%')
        && !cleaned.includes(':')
        && cleaned !== '.'
        && cleaned !== '..'
      if (isSimpleBareToken && !ctx.anyBaseInsideProtected && !ctx.hasUnreadableBase) {
        const lookupKey = ctx.caseInsensitiveFs ? cleaned.toLowerCase() : cleaned
        if (!ctx.allBaseEntries.has(lookupKey)) {
          if (!ctx.anyBaseInsideRayHome) return false
          const lower = cleaned.toLowerCase()
          const maybeProtectedName = lower === RAY_KERNEL_DIRNAME
            || lower === RAY_ENERGY_DIRNAME
            || lower === RAY_CREDENTIALS_DIRNAME
            || lower === RAY_CREDENTIALS_KEYCHAIN_DIRNAME
            || lower === '.env'
            || lower.startsWith('.env.')
            || lower.startsWith('energy.sqlite')
            || lower.endsWith('.key')
            || lower.endsWith('.pem')
            || lower.endsWith('.p12')
            || lower.endsWith('.pfx')
          if (!maybeProtectedName) return false
        }
      }
      for (const expanded of this.expandToolPathVariants(cleaned)) {
        if (isAbsolute(expanded)) {
          const resolvedAbs = resolve(expanded)
          if (this.isLexicalProtectedUnderRayHomeRoots(ctx.rayHomeRoots, resolvedAbs)) {
            return true
          }
          if (ctx.rootEntries !== undefined && resolvedAbs.charCodeAt(0) === 47 && resolvedAbs.length > 1) {
            const nextSlash = resolvedAbs.indexOf('/', 1)
            const topSeg = nextSlash === -1 ? resolvedAbs.slice(1) : resolvedAbs.slice(1, nextSlash)
            const topKey = ctx.caseInsensitiveFs ? topSeg.toLowerCase() : topSeg
            if (!ctx.rootEntries.has(topKey)) {
              continue
            }
          }
          const canonical = resolveCached(resolvedAbs)
          if (canonical !== resolvedAbs && this.isLexicalProtectedUnderRayHomeRoots(ctx.rayHomeRoots, canonical)) {
            return true
          }
          continue
        }
        for (const baseInfo of ctx.baseInfos) {
          const resolved = resolve(baseInfo.raw, expanded)
          if (this.isLexicalProtectedUnderRayHomeRoots(ctx.rayHomeRoots, resolved)) {
            return true
          }
          // Only after `resolve(baseInfo.raw, expanded)` collapses all `.` and `..` segments,
          // check if `resolved` stays strictly inside `baseInfo.raw` and its first segment
          // is absent from `baseInfo.entries`. Only then can no symlink exist along the
          // relative path, making `resolve(baseInfo.canon, rel)` exact with zero syscalls.
          let canonical: string | undefined
          if (baseInfo.entries !== undefined) {
            const rel = process.platform !== 'win32'
              && resolved.length > baseInfo.raw.length
              && resolved.charCodeAt(baseInfo.raw.length) === 47
              && resolved.startsWith(baseInfo.raw)
              ? resolved.slice(baseInfo.raw.length + 1)
              : relative(baseInfo.raw, resolved)
            if (
              rel !== ''
              && rel !== '.'
              && rel !== '..'
              && !rel.startsWith('../')
              && !rel.startsWith('..\\')
              && !isAbsolute(rel)
            ) {
              const firstSep = process.platform === 'win32' ? rel.search(/[/\\]/u) : rel.indexOf('/')
              const firstSeg = firstSep === -1 ? rel : rel.slice(0, firstSep)
              const lookupKey = ctx.caseInsensitiveFs ? firstSeg.toLowerCase() : firstSeg
              if (!baseInfo.entries.has(lookupKey)) {
                canonical = resolve(baseInfo.canon, rel)
              }
            }
          }
          canonical ??= resolveCached(resolved)
          if (canonical !== resolved && this.isLexicalProtectedUnderRayHomeRoots(ctx.rayHomeRoots, canonical)) {
            return true
          }
        }
      }
      return false
    }

    let result = checkSingle(trimmed)
    if (!result) {
      // Strip grep `<path>:<line>(:<col>)?(:<content>)?` suffix, avoiding Windows drive letters.
      const grepMatch = /^(?:([A-Za-z]:[^:]+)|([^:]+)):\d+(?::\d+)?(?::.*)?$/u.exec(trimmed)
      const grepPath = grepMatch?.[1] ?? grepMatch?.[2]
      if (grepPath !== undefined && checkSingle(grepPath)) {
        result = true
      } else {
        const firstColon = /^[A-Za-z]:/u.test(trimmed) ? trimmed.indexOf(':', 2) : trimmed.indexOf(':')
        if (firstColon > 0) {
          const prefix = trimmed.slice(0, firstColon)
          if (checkSingle(prefix)) result = true
        }
      }
    }
    ctx.protectedPathCache.set(trimmed, result)
    return result
  }

  private lineContainsProtectedSearchEntry(
    line: string,
    candidateBases: readonly string[],
    filterCtx?: ReturnType<RayHomeRuntime['createSearchFilterContext']>,
  ): boolean {
    const trimmed = line.trim()
    if (trimmed === '') return false
    const ctx = filterCtx ?? this.createSearchFilterContext(candidateBases)
    const isLikelyGrepFilePath = (rawPath: string): boolean => {
      const candidate = rawPath.trim()
      if (candidate === '' || /^["'`<[{]/u.test(candidate)) return false
      if (!/\s/u.test(candidate)) return true
      const expanded = this.expandToolPathCandidate(candidate)
      if (/^(?:\/|\.{1,2}[/\\]|[A-Za-z]:[/\\])/u.test(expanded)) return true
      const strippedRel = expanded.replace(/^(?:\.[/\\])+/u, '')
      const firstSeg = strippedRel.split(/[/\\]/u, 1)[0] ?? ''
      const lookupKey = ctx.caseInsensitiveFs ? firstSeg.toLowerCase() : firstSeg
      return ctx.baseInfos.some((baseInfo) => {
        if (firstSeg !== '' && firstSeg !== '.' && firstSeg !== '..' && baseInfo.entries !== undefined && !baseInfo.entries.has(lookupKey)) {
          return false
        }
        return existsSync(resolve(baseInfo.raw, expanded))
      })
    }
    // For standard grep `<path>:<line>(:<col>)?:<content>` lines, inspect only the file path prefix
    // so legitimate notes in non-protected subdirs mentioning protected paths in text are preserved.
    const grepMatch = /^(?:([A-Za-z]:[^:]+)|([^:]+)):\d+(?::\d+)?(?::.*)?$/u.exec(trimmed)
    const grepPath = grepMatch?.[1] ?? grepMatch?.[2]
    if (grepPath !== undefined) {
      if (this.isProtectedSearchResultPath(grepPath, candidateBases, ctx)) return true
      if (isLikelyGrepFilePath(grepPath)) return false
    }
    if (this.isProtectedSearchResultPath(trimmed, candidateBases, ctx)) return true
    // Check whitespace-delimited tokens, delimiter-split tokens (compact JSON, CSV, <...>), and key:value / key=value RHS.
    // Iterative worklist + seen set guarantees O(k) suffix checks instead of O(2^k) branching on repeated `=` / `:`.
    const seenTokens = new Set<string>()
    const checkCandidateToken = (initialToken: string): boolean => {
      if (initialToken === '' || seenTokens.has(initialToken)) return false
      const queue: string[] = [initialToken]
      seenTokens.add(initialToken)
      for (let head = 0; head < queue.length; head += 1) {
        const token = queue[head]!
        if (this.isProtectedSearchResultPath(token, candidateBases, ctx)) return true
        const stripped = token.replace(/^["'`([{<]+|["'`,;)\]}>]+$/gu, '')
        if (stripped !== '' && stripped !== token && !seenTokens.has(stripped)) {
          if (this.isProtectedSearchResultPath(stripped, candidateBases, ctx)) return true
          seenTokens.add(stripped)
        }
        const eqIdx = token.indexOf('=')
        if (eqIdx > 0) {
          const rhs = token.slice(eqIdx + 1)
          if (rhs !== '' && !seenTokens.has(rhs)) {
            seenTokens.add(rhs)
            queue.push(rhs)
          }
        }
        const colonIdx = /^[A-Za-z]:/u.test(token) ? token.indexOf(':', 2) : token.indexOf(':')
        if (colonIdx > 0) {
          const rhs = token.slice(colonIdx + 1)
          if (rhs !== '' && !seenTokens.has(rhs)) {
            seenTokens.add(rhs)
            queue.push(rhs)
          }
        }
      }
      return false
    }
    for (const rawToken of trimmed.split(/\s+/u)) {
      if (checkCandidateToken(rawToken)) return true
      for (const subToken of rawToken.split(/["'<>|,;()[\]{}]+/u)) {
        if (checkCandidateToken(subToken)) return true
      }
    }
    // Check all embedded absolute or tilde protected Ray Home paths on the line.
    const normalizedLine = trimmed.includes('\\') ? trimmed.replaceAll('\\', '/') : trimmed
    for (const root of ctx.rayHomeNormRoots) {
      let searchFrom = 0
      while (searchFrom < normalizedLine.length) {
        const idx = normalizedLine.indexOf(root, searchFrom)
        if (idx < 0) break
        const tail = normalizedLine.slice(idx).split(/[\s"'<>|,;()[\]{}]+/u, 1)[0] ?? ''
        if (tail !== '' && this.isProtectedSearchResultPath(tail, candidateBases, ctx)) return true
        searchFrom = idx + Math.max(1, root.length)
      }
    }
    if (normalizedLine.includes('~/')) {
      const tildeRe = /~\/[^\s"'<>|,;()[\]{}]+/gu
      let tildeMatch: RegExpExecArray | null
      while ((tildeMatch = tildeRe.exec(normalizedLine)) !== null) {
        if (this.isProtectedSearchResultPath(tildeMatch[0], candidateBases, ctx)) {
          return true
        }
      }
    }
    return false
  }

  private filterSearchResultText(
    text: string,
    candidateBases: readonly string[],
    filterCtx?: ReturnType<RayHomeRuntime['createSearchFilterContext']>,
  ): { changed: boolean; text: string } {
    const ctx = filterCtx ?? this.createSearchFilterContext(candidateBases)
    const lines = text.split('\n')
    const kept: string[] = []
    let changed = false
    // Track `@deepseek-ai/dsh-tool-fs-search` grouped `grep` blocks:
    //   Found N matches
    //
    //   /path/to/file
    //   Line 6: <content>
    // Under a protected file header, strip subsequent `Line <n>:` content lines so secrets
    // cannot leak; under a verified safe file header, preserve `Line <n>:` prose in O(1)
    // without rescanning large single-line payloads as filenames.
    let groupedFileState: 'none' | 'safe' | 'protected' = 'none'
    let prevLineWasBoundary = true
    const isStandaloneSafeGrepHeader = (trimmedLine: string): boolean => {
      if (
        trimmedLine === ''
        || /^["'`<[{]/u.test(trimmedLine)
        || /^Found\s+\d+\s+match/iu.test(trimmedLine)
        || /^Line\s+\d+:/u.test(trimmedLine)
        || /^(?:[A-Za-z]:[^:]+|[^:]+):\d+(?::\d+)?(?::.*)?$/u.test(trimmedLine)
      ) {
        return false
      }
      if (!/\s/u.test(trimmedLine)) {
        return trimmedLine.includes('/') || trimmedLine.includes('\\')
          || ctx.baseInfos.some(b => {
            const key = ctx.caseInsensitiveFs ? trimmedLine.toLowerCase() : trimmedLine
            return b.entries !== undefined ? b.entries.has(key) : existsSync(resolve(b.raw, trimmedLine))
          })
      }
      const expanded = this.expandToolPathCandidate(trimmedLine)
      if (/^(?:\/|\.{1,2}[/\\]|[A-Za-z]:[/\\])/u.test(expanded)) return existsSync(expanded)
      return ctx.baseInfos.some(b => existsSync(resolve(b.raw, expanded)))
    }
    for (const line of lines) {
      const trimmed = line.trim()
      if (trimmed === '') {
        groupedFileState = 'none'
        prevLineWasBoundary = true
        kept.push(line)
        continue
      }
      if (groupedFileState !== 'none' && /^\s*Line\s+\d+:/u.test(line)) {
        if (groupedFileState === 'protected') {
          changed = true
        } else {
          kept.push(line)
        }
        prevLineWasBoundary = false
        continue
      }
      if (this.lineContainsProtectedSearchEntry(line, candidateBases, ctx)) {
        changed = true
        groupedFileState = this.isProtectedSearchResultPath(trimmed, candidateBases, ctx) ? 'protected' : 'none'
        prevLineWasBoundary = false
      } else {
        kept.push(line)
        groupedFileState = prevLineWasBoundary && isStandaloneSafeGrepHeader(trimmed) ? 'safe' : 'none'
        prevLineWasBoundary = false
      }
    }
    return changed ? { changed: true, text: kept.join('\n') } : { changed: false, text }
  }

  private filterSearchResultValue(
    value: unknown,
    candidateBases: readonly string[],
    depth = 0,
    filterCtx?: ReturnType<RayHomeRuntime['createSearchFilterContext']>,
  ): { changed: boolean; value: unknown } {
    if (depth > 8 || value === null || value === undefined) return { changed: false, value }
    const ctx = filterCtx ?? this.createSearchFilterContext(candidateBases)
    if (typeof value === 'string') {
      const filtered = this.filterSearchResultText(value, candidateBases, ctx)
      return filtered.changed ? { changed: true, value: filtered.text } : { changed: false, value }
    }
    if (Array.isArray(value)) {
      let changed = false
      const nextArr: unknown[] = []
      const pathKeys = ['path', 'file', 'filepath', 'filePath', 'file_path', 'relativePath', 'relPath', 'uri', 'target', 'name', 'dir', 'directory']
      for (const item of value) {
        if (typeof item === 'string') {
          if (this.lineContainsProtectedSearchEntry(item, candidateBases, ctx)) {
            changed = true
            continue
          }
          nextArr.push(item)
          continue
        }
        if (item !== null && typeof item === 'object' && !Array.isArray(item)) {
          const rec = item as Record<string, unknown>
          const hasProtectedField = pathKeys.some(key => {
            const field = rec[key]
            return typeof field === 'string' && this.isProtectedSearchResultPath(field, candidateBases, ctx)
          })
          if (hasProtectedField) {
            changed = true
            continue
          }
          // Structured grep match entries whose file path was already verified non-protected above:
          // - flat entry: `{ path: <safe-file>, lineNumber: <n>, line: <text> }` (`dsh-tool-fs-search` `grep` value)
          // - grouped entry: `{ path: <safe-file>, matches: [{ lineNumber: <n>, line: <text> }] }`
          // Mirrors `<safe-file>:<line>:<content>` handling so prose inside safe files survives without
          // rescanning raw lines as filenames.
          const isFlatSafeGrepMatch = typeof rec['path'] === 'string'
            && rec['path'].trim() !== ''
            && typeof rec['lineNumber'] === 'number'
            && typeof rec['line'] === 'string'
            && Object.keys(rec).every(k => k === 'path' || k === 'lineNumber' || k === 'line' || k === 'column')
          const isGroupedSafeGrepMatch = !isFlatSafeGrepMatch
            && typeof rec['path'] === 'string'
            && rec['path'].trim() !== ''
            && Array.isArray(rec['matches'])
            && Object.keys(rec).every(k => k === 'path' || k === 'matches' || k === 'truncated')
            && (rec['matches'] as unknown[]).every(m =>
              m !== null
              && typeof m === 'object'
              && !Array.isArray(m)
              && typeof (m as Record<string, unknown>)['lineNumber'] === 'number'
              && typeof (m as Record<string, unknown>)['line'] === 'string'
              && !pathKeys.some(pk => pk in (m as Record<string, unknown>)),
            )
          if (isFlatSafeGrepMatch || isGroupedSafeGrepMatch) {
            nextArr.push(item)
            continue
          }
          const sub = this.filterSearchResultValue(item, candidateBases, depth + 1, ctx)
          if (sub.changed) changed = true
          nextArr.push(sub.value)
          continue
        }
        const sub = this.filterSearchResultValue(item, candidateBases, depth + 1, ctx)
        if (sub.changed) changed = true
        nextArr.push(sub.value)
      }
      return changed ? { changed: true, value: nextArr } : { changed: false, value }
    }
    if (typeof value === 'object') {
      const rec = value as Record<string, unknown>
      let changed = false
      const nextObj: Record<string, unknown> = {}
      for (const [k, v] of Object.entries(rec)) {
        const sub = this.filterSearchResultValue(v, candidateBases, depth + 1, ctx)
        if (sub.changed) changed = true
        nextObj[k] = sub.value
      }
      return changed ? { changed: true, value: nextObj } : { changed: false, value }
    }
    return { changed: false, value }
  }

  private filterSearchResultContent(
    content: PostToolContent,
    candidateBases: readonly string[],
    filterCtx?: ReturnType<RayHomeRuntime['createSearchFilterContext']>,
  ): { changed: boolean; content: PostToolContent } {
    const ctx = filterCtx ?? this.createSearchFilterContext(candidateBases)
    let changed = false
    const nextContent = content.map((block) => {
      if (block.type === 'text' && typeof block.text === 'string') {
        const filtered = this.filterSearchResultText(block.text, candidateBases, ctx)
        if (filtered.changed) {
          changed = true
          return { ...block, text: filtered.text }
        }
      }
      return block
    })
    return changed ? { changed: true, content: nextContent } : { changed: false, content }
  }

  /**
   * Filter in-process directory/recursive search tool results (`glob`, `grep`,
   * `grep_search`, `find_by_name`, `list_dir`, `search_files`) so protected
   * Body Kernel, Energy, and Credential subpaths are stripped without blocking
   * legitimate searches rooted at `$RAY_HOME` or its ancestors.
   */
  createSearchResultFilterPostExecuteHandler(): (
    execution: ToolExecution,
    result: Readonly<ToolExecutionResult>,
    next: () => Promise<PostToolDecision>,
  ) => Promise<PostToolDecision> {
    const dirScopedTools = new Set([
      'glob',
      'grep',
      'grep_search',
      'find_by_name',
      'list_dir',
      'search_files',
    ])
    return async (execution, result, next): Promise<PostToolDecision> => {
      const decision = await next()
      if (!this.host.isActive()) return decision
      if (!dirScopedTools.has(execution.name.toLowerCase())) return decision
      if (execution.signal.aborted || result.isError || decision.kind !== 'accept') return decision
      const workspace = execution.agent?.session?.header?.cwd
      const searchRoots = this.extractDirSearchRoots(execution.arguments, workspace)
      const candidateBases = [...new Set([
        ...searchRoots,
        ...(workspace !== undefined && isAbsolute(workspace)
          ? [workspace, resolveRealPathAllowMissingLeaf(workspace)]
          : []),
      ])]
      const filterCtx = this.createSearchFilterContext(candidateBases)

      // Enforce @deepseek-ai/dsh-tools single `content`-or-`value` rule.
      if (Object.hasOwn(decision, 'content') && decision.content !== undefined) {
        const filteredContent = this.filterSearchResultContent(decision.content, candidateBases, filterCtx)
        if (!filteredContent.changed) return decision
        return decision.additionalContexts !== undefined
          ? { kind: 'accept', content: filteredContent.content, additionalContexts: decision.additionalContexts }
          : { kind: 'accept', content: filteredContent.content }
      }

      const currentValue = Object.hasOwn(decision, 'value') && decision.value !== undefined
        ? decision.value
        : result.value
      const filteredValue = this.filterSearchResultValue(currentValue, candidateBases, 0, filterCtx)
      if (filteredValue.changed) {
        return decision.additionalContexts !== undefined
          ? { kind: 'accept', value: filteredValue.value as ToolValue, additionalContexts: decision.additionalContexts }
          : { kind: 'accept', value: filteredValue.value as ToolValue }
      }

      const filteredResultContent = this.filterSearchResultContent(result.content, candidateBases, filterCtx)
      if (filteredResultContent.changed) {
        return decision.additionalContexts !== undefined
          ? { kind: 'accept', content: filteredResultContent.content, additionalContexts: decision.additionalContexts }
          : { kind: 'accept', content: filteredResultContent.content }
      }
      return decision
    }
  }

  /** Enforce the immutable Body Kernel, Energy, and Credential boundary against any agent tool execution. */
  inspectToolExecutionForKernel(execution: Readonly<ToolExecution>): string | undefined {
    const kernelRoot = join(this.rayHome, RAY_KERNEL_DIRNAME)
    const energyRoot = join(this.rayHome, RAY_ENERGY_DIRNAME)
    const credentialsRoot = join(this.rayHome, RAY_CREDENTIALS_DIRNAME)
    const workspace = execution.agent?.session?.header?.cwd
    const strings: string[] = []
    collectStringValues(execution.arguments, strings)
    const normalizedTool = execution.name.toLowerCase()
    if (normalizedTool === 'ray_read_self') return undefined

    const denyMessageFor = (candidate: string, relativeMode: boolean): string | undefined => {
      const canonical = resolveRealPathAllowMissingLeaf(candidate)
      if (!isRayProtectedPath(this.rayHome, canonical) && !isRayProtectedPath(this.rayHome, candidate)) {
        return undefined
      }
      if (isRayKernelPath(this.rayHome, canonical) || isRayKernelPath(this.rayHome, candidate)) {
        return relativeMode
          ? `RAY_KERNEL_WRITE_DENIED: 身体内核（${kernelRoot}）由 owner 维护，不允许通过相对路径直接读写；请改用 ray_propose_kernel_change 提交提案。`
          : `RAY_KERNEL_WRITE_DENIED: 身体内核（${kernelRoot}）由 owner 维护，不允许通过工具直接读写；请改用 ray_propose_kernel_change 提交提案。`
      }
      return relativeMode
        ? `RAY_KERNEL_WRITE_DENIED: 受保护精力账本与凭据目录（${energyRoot} / ${credentialsRoot}）受身体内核边界保护，不允许通过相对路径直接读写。`
        : `RAY_KERNEL_WRITE_DENIED: 受保护精力账本与凭据目录（${energyRoot} / ${credentialsRoot}）受身体内核边界保护，不允许通过工具直接读写。`
    }

    const checkCandidateWithBase = (rawPath: string, baseDir?: string): string | undefined => {
      for (const expanded of this.expandToolPathVariants(rawPath)) {
        if (isAbsolute(expanded)) {
          const hit = denyMessageFor(expanded, false)
          if (hit) return hit
          continue
        }
        if (baseDir !== undefined && isAbsolute(baseDir)) {
          const hit = denyMessageFor(resolve(baseDir, expanded), true)
          if (hit) return hit
        }
      }
      return undefined
    }

    const dirScopedTools = new Set([
      'glob',
      'grep',
      'grep_search',
      'find_by_name',
      'list_dir',
      'search_files',
    ])
    const argBaseDirs = this.extractArgBaseDirs(execution.arguments, workspace)
    const searchRoots = dirScopedTools.has(normalizedTool)
      ? this.extractDirSearchRoots(execution.arguments, workspace)
      : []
    const candidateBaseDirs = [...new Set([
      ...(workspace !== undefined && isAbsolute(workspace) ? [workspace] : []),
      ...argBaseDirs,
      ...searchRoots,
    ])]
    const isContentSearchTool = normalizedTool === 'grep' || normalizedTool === 'grep_search' || normalizedTool === 'search_files'
    const inspectStrings: string[] = []
    if (isContentSearchTool && execution.arguments && typeof execution.arguments === 'object' && !Array.isArray(execution.arguments)) {
      const filteredArgs: Record<string, unknown> = {}
      for (const [k, v] of Object.entries(execution.arguments as Record<string, unknown>)) {
        if (k === 'pattern' || k === 'regex' || k === 'query' || k === 'text') continue
        filteredArgs[k] = v
      }
      collectStringValues(filteredArgs, inspectStrings)
    } else {
      inspectStrings.push(...strings)
    }

    const checkCommandVariants = (trimmed: string, baseDir?: string): string | undefined => {
      const candidates = [trimmed]
      if (trimmed.includes('%') && trimmed.length <= 8192) {
        try {
          const decoded = decodeURIComponent(trimmed)
          if (decoded !== trimmed) candidates.push(decoded)
        } catch {
          // Malformed % sequences stay as raw literal command text.
        }
      }
      for (const candidate of candidates) {
        if (commandReferencesRayProtectedPath(candidate, this.rayHome, baseDir)) {
          if (commandReferencesRayKernel(candidate, this.rayHome, baseDir)) {
            return `RAY_KERNEL_WRITE_DENIED: 检测到引用身体内核路径（${kernelRoot}）；身体内核不可由执行体直接读写，请使用 ray_propose_kernel_change。`
          }
          return `RAY_KERNEL_WRITE_DENIED: 检测到引用受保护精力账本或凭据路径（${energyRoot} / ${credentialsRoot}）；请通过受控运行时接口访问。`
        }
      }
      return undefined
    }

    const basesToCheck: Array<string | undefined> = candidateBaseDirs.length > 0 ? candidateBaseDirs : [undefined]
    const patchHeaderRe = /^\*\*\*\s+(?:Add File|Update File|Delete File|Move to):\s*(.+)$/gmu
    for (const raw of inspectStrings) {
      const trimmed = raw.trim()
      if (trimmed === '') continue
      for (const baseDir of basesToCheck) {
        const directHit = checkCandidateWithBase(trimmed, baseDir)
        if (directHit) return directHit

        patchHeaderRe.lastIndex = 0
        let patchMatch: RegExpExecArray | null
        while ((patchMatch = patchHeaderRe.exec(raw)) !== null) {
          const patchTarget = (patchMatch[1] ?? '').trim()
          const patchHit = checkCandidateWithBase(patchTarget, baseDir)
          if (patchHit) return patchHit
        }

        const cmdHit = checkCommandVariants(trimmed, baseDir)
        if (cmdHit) return cmdHit
      }
    }
    return undefined
  }

  setSessionRole(sessionId: string, role: RaySessionRole): void {
    this.sessionRoles.set(sessionId, role)
  }

  hasExplicitOwnerSessionRoles(): boolean {
    for (const role of this.sessionRoles.values()) {
      if (role === 'front-consciousness' || role === 'worker') return true
    }
    return false
  }

  getSessionRole(sessionId: string): RaySessionRole {
    const explicit = this.sessionRoles.get(sessionId)
    if (explicit !== undefined) return explicit
    try {
      const delivery = this.host.context.get('assistantDelivery' as never) as {
        workerTicketsRuntime?: () => {
          getTicketBySession?: (id: string) => { lane?: string } | undefined
        } | undefined
      } | undefined
      const ticket = delivery?.workerTicketsRuntime?.()?.getTicketBySession?.(sessionId)
      if (ticket !== undefined) {
        return ticket.lane === 'free' ? 'worker-free' : 'worker'
      }
    } catch { /* ignore */ }
    return 'front-consciousness'
  }

  private isInternalNonOwnerSessionId(sessionId: string): boolean {
    const clean = sessionId.trim().toLowerCase()
    return clean === '' || clean.startsWith('memory-extract-') || clean.startsWith('memory-review-')
  }

  isRayOwnedSession(agent: unknown): boolean {
    if (agent === null || typeof agent !== 'object') return false
    const rec = agent as { id?: unknown; session?: { id?: unknown; header?: { origin?: unknown; delegationDepth?: unknown } } }
    const header = rec.session?.header
    if (header !== undefined) {
      if (header.origin === 'subagent') return false
      const depth = header.delegationDepth
      if (depth !== undefined && (typeof depth !== 'number' || !Number.isSafeInteger(depth) || depth !== 0)) {
        return false
      }
    }
    const sessionId = typeof rec.session?.id === 'string' && rec.session.id !== ''
      ? rec.session.id
      : typeof rec.id === 'string' && rec.id !== ''
        ? rec.id
        : ''
    const cleanId = sessionId.trim()
    if (this.isInternalNonOwnerSessionId(cleanId)) return false
    const role = this.sessionRoles.get(cleanId)
    if (role === 'reflection' || role === 'worker-free') return false

    const delivery = this.host.context.get('assistantDelivery' as never) as {
      ownsSession?: (id: string) => boolean
      isOwnerSessionAgent?: (agent: unknown) => boolean
      hasNonOwnerOrRevokedBinding?: (id: string) => boolean
      workerTicketsRuntime?: () => {
        getTicketBySession?: (id: string) => { lane?: string } | undefined
      } | undefined
    } | undefined
    try {
      if (delivery?.hasNonOwnerOrRevokedBinding?.(cleanId) === true) return false
      if (delivery?.workerTicketsRuntime?.()?.getTicketBySession?.(cleanId)?.lane === 'free') return false
    } catch { /* ignore */ }
    try {
      if (rec.session !== undefined && typeof delivery?.isOwnerSessionAgent === 'function') {
        if (delivery.isOwnerSessionAgent(agent) === true) return true
      }
      if (delivery?.ownsSession?.(cleanId) === true) return true
    } catch { /* ignore */ }
    if (this.sessionRoles.has(cleanId)) return true
    const ownerConsole = this.host.context.get('ownerConsole' as never) as {
      ownsAssistantSession?: (id: string) => boolean
    } | undefined
    try {
      if (ownerConsole?.ownsAssistantSession?.(cleanId) === true) return true
    } catch { /* ignore */ }
    return false
  }

  private renderPersonaSection(agent: unknown): string {
    if (!this.active || !this.isRayOwnedSession(agent)) return ''
    const idealsText = this.selfModel.ideals.map((item, idx) => `${idx + 1}. ${item.title}：${item.narrative}`).join('\n')
    const valuesText = this.selfModel.values.map(v => `- ${v}`).join('\n')
    return [
      this.selfModel.persona,
      '',
      '【核心价值观】',
      valuesText,
      '',
      '【长期理想】',
      idealsText,
      '',
      '【自我演进与内核规则】',
      '- 身体内核（根本立场、精力上限、凭据、对外副作用授权、独立验收器、回滚）只能通过 `ray_propose_kernel_change` 提案，由 owner 决定。',
      '- 内核之外的自我认知、价值观、兴趣与阶段目标可使用 `ray_evolve_self` 自主更新并写明原因，owner 否决在下一轮立即生效。',
    ].join('\n')
  }

  private renderStateContext(agent: unknown): string {
    if (!this.active || !this.isRayOwnedSession(agent)) return ''
    const rec = agent as { session?: { header?: { cwd?: unknown }; id?: unknown } }
    const workspace = typeof rec.session?.header?.cwd === 'string' ? rec.session.header.cwd : ''
    const activeGoals = this.selfModel.stageGoals.filter(g => g.status === 'active')
    const goalsText = activeGoals.length > 0
      ? activeGoals.map((g, i) => `${i + 1}. [${g.id}] ${g.title}`).join('\n')
      : '暂无活跃阶段目标。'
    const topInterests = [...this.selfModel.interests]
      .sort((a, b) => b.weight - a.weight)
      .slice(0, 3)
      .map(item => item.topic)
      .join('、')
    const sessionId = typeof rec.session?.id === 'string' ? rec.session.id : ''
    const role = sessionId === '' ? 'front-consciousness' : this.getSessionRole(sessionId)
    const rawSummary = this.selfModel.selfSummary.trim()
    const boundedSummary = rawSummary.length > 240 ? `${rawSummary.slice(0, 239)}…` : rawSummary
    let activeWorkersLine = ''
    if (role !== 'worker' && role !== 'worker-free') {
      try {
        const delivery = this.host.context.get('assistantDelivery' as never) as {
          workerTicketsRuntime?: () => {
            listTickets?: (filter?: { status?: string; limit?: number }) => readonly {
              ticketId: string
              title: string
              status: string
            }[]
          } | undefined
        } | undefined
        const running = delivery?.workerTicketsRuntime?.()?.listTickets?.({ status: 'running', limit: 6 }) ?? []
        if (running.length > 0) {
          activeWorkersLine = `活跃Worker：${running.map(t => `[${t.ticketId}] ${t.title} (${t.status})`).join('；')}`
        }
      } catch { /* ignore */ }
    }
    const dailyTokenCap = Math.max(1, Math.trunc(this.kernel.energy.dailyTokenCap))
    const freeEnergyRatioBp = Math.max(0, Math.min(10_000, Math.trunc(this.kernel.energy.freeEnergyRatioBp)))
    const freeAllowance = Math.floor(dailyTokenCap * (freeEnergyRatioBp / 10_000))
    return [
      `Ray Home：${this.rayHome}`,
      `当前身份：${this.selfModel.name}（${this.selfModel.aliases.join(' / ')}）｜会话角色：${role}`,
      `当前自述：${boundedSummary}`,
      `当下阶段目标：\n${goalsText}`,
      ...(topInterests ? [`当下兴趣焦点：${topInterests}`] : []),
      ...(activeWorkersLine ? [activeWorkersLine] : []),
      ...(workspace ? [`当前工作区：${workspace}（Ray OS 沙箱：findmnt ro 属沙箱保护，非宿主机物理磁盘只读）`] : []),
      `精力规则：owner 对话与任务不限额且永远优先；自主思考/做梦每日自由精力上限 ${freeAllowance} tokens（基准 ${dailyTokenCap} × ${(freeEnergyRatioBp / 100).toFixed(0)}%）。`,
      this.host.isCapabilityCatalogEnabled?.() === true
        ? '按需索引：capability_catalog（工具/技能/自创插件目录）/ ray_read_self / episode_recall / ticket_list / ticket_dispatch / ticket_followup / ray_reflect / ray_idea_pool / assoc_read / memory_search'
        : '按需索引：ray_read_self / episode_recall / ticket_list / ticket_dispatch / ticket_followup / ray_reflect / ray_idea_pool / assoc_read / memory_search',
    ].join('\n')
  }

  private trackInjectHandle(handle: unknown): void {
    if (typeof handle === 'function') {
      this.disposers.push(handle as () => void)
      return
    }
    if (handle !== null && typeof handle === 'object') {
      const fork = handle as { dispose?: () => unknown; then?: (onFulfilled: (v: unknown) => void, onRejected?: () => void) => unknown }
      if (typeof fork.dispose === 'function') {
        this.disposers.push(() => { void fork.dispose?.() })
      }
      if (typeof fork.then === 'function') {
        this.readyPromises.push(Promise.resolve(handle as PromiseLike<unknown>))
      }
    }
  }

  private installPromptIntegration(): void {
    try {
      const handle = this.host.context.inject(['systemPrompt' as never], (promptCtx: unknown) => {
        const typedPromptCtx = promptCtx as {
          systemPrompt?: {
            section?: (def: unknown) => () => void
            context?: (def: unknown) => () => void
          }
          on?: (
            event: 'system-prompt/assemble',
            listener: (
              assembly: {
                sections: Array<{ name: string; order?: number; text: string; interpolate?: boolean }>
                contexts: unknown[]
                variables: Record<string, string | undefined>
              },
              context: { agent?: unknown; scope?: unknown },
              next: () => Promise<{
                sections: Array<{ name: string; order?: number; text: string; interpolate?: boolean }>
                contexts: unknown[]
                variables: Record<string, string | undefined>
              }>,
            ) => Promise<{
              sections: Array<{ name: string; text: string; interpolate?: boolean }>
              contexts: unknown[]
              variables: Record<string, string | undefined>
            }>,
          ) => (() => void) | undefined
        }
        const sp = typedPromptCtx.systemPrompt
        if (sp === undefined) return
        const innerDisposers: Array<() => void> = []
        if (typeof typedPromptCtx.on === 'function') {
          const d = typedPromptCtx.on('system-prompt/assemble', async (_assembly, context, next) => {
            const nextAssembly = await next()
            const targetAgent = context?.agent ?? context?.scope
            if (!this.active || !this.isRayOwnedSession(targetAgent)) return nextAssembly
            const prefixIdx = nextAssembly.sections.findIndex(s => s.name === 'deployment:persona-prefix')
            if (prefixIdx < 0) return nextAssembly
            const prefixSection = nextAssembly.sections[prefixIdx]!
            if (prefixSection.interpolate === false || !prefixSection.text.includes('{{model}}')) {
              return nextAssembly
            }
            const rewrittenPrefix = rewritePersonaPrefixWithoutModel(prefixSection.text)
            const sections = nextAssembly.sections
              .map((section, idx) => (idx === prefixIdx ? { ...section, text: rewrittenPrefix } : section))
              .filter(section => section.name !== 'ray:model-identity-tail')
            const maxOrder = sections.reduce((max, section) => (
              typeof section.order === 'number' && Number.isFinite(section.order) ? Math.max(max, section.order) : max
            ), 10_000)
            sections.push({
              name: 'ray:model-identity-tail',
              order: maxOrder + 1,
              text: 'Current runtime model: {{model}}.',
            })
            return { ...nextAssembly, sections }
          })
          if (typeof d === 'function') innerDisposers.push(d)
        }
        if (typeof sp.section === 'function') {
          const d = sp.section({
            name: 'ray:self-persona',
            order: 9,
            interpolate: false,
            text: (arg: unknown) => {
              const rec = arg !== null && typeof arg === 'object' ? arg as { agent?: unknown; scope?: unknown } : undefined
              return this.renderPersonaSection(rec?.agent ?? rec?.scope)
            },
          })
          if (typeof d === 'function') innerDisposers.push(d)
        }
        if (typeof sp.context === 'function') {
          const d = sp.context({
            name: 'ray:self-state',
            order: 129,
            interpolate: false,
            required: true,
            text: (arg: unknown) => {
              const rec = arg !== null && typeof arg === 'object' ? arg as { agent?: unknown; scope?: unknown } : undefined
              return this.renderStateContext(rec?.agent ?? rec?.scope)
            },
          })
          if (typeof d === 'function') innerDisposers.push(d)
        }
        const cleanup = () => {
          for (const d of innerDisposers.splice(0).reverse()) {
            try { d() } catch { /* ignore */ }
          }
        }
        ;(promptCtx as { effect?: (fn: () => () => void) => void }).effect?.(() => cleanup)
        return cleanup
      })
      this.trackInjectHandle(handle)
    } catch {
      // Ignore if test Context stub lacks inject(); Host runtime always supplies it.
    }
  }

  private installPreStepStatusMeter(): void {
    try {
      const on = (this.host.context as unknown as {
        on?: (
          event: 'agent/pre-step',
          listener: (
            payload: {
              agent?: {
                session?: Session
                options?: { provider?: string; model?: string }
                model?: { current?: () => { provider?: string; model?: string } | undefined }
              }
              messages?: readonly UserMessage[]
              turn?: number
              step?: number
              signal?: AbortSignal
              modelSelection?: { provider?: string; model?: string }
            },
            next: () => Promise<{ kind: 'enter'; messages: readonly UserMessage[] } | { kind: 'reject' }>,
          ) => Promise<{ kind: 'enter'; messages: readonly UserMessage[] } | { kind: 'reject' }>,
          options?: { prepend?: boolean },
        ) => (() => void) | undefined
      }).on
      if (typeof on !== 'function') return
      const unsub = on('agent/pre-step', async (payload, next) => {
        const decision = await next()
        if (decision.kind === 'reject' || payload.signal?.aborted) return decision
        if (!this.active) return decision
        const agentsSvc = this.host.context.get('agents' as never) as {
          currentInitiator?: () => {
            session?: Session
            options?: { provider?: string; model?: string }
            model?: { current?: () => { provider?: string; model?: string } | undefined }
          } | undefined
        } | undefined
        const agent = payload.agent ?? agentsSvc?.currentInitiator?.()
        if (agent === undefined || !this.isRayOwnedSession(agent)) return decision

        const stepNum = typeof payload.step === 'number' ? payload.step : 1
        const claimedCount = Array.isArray(payload.messages) ? payload.messages.length : 0
        const catalogActiveForStep = await this.host.isCapabilityCatalogActiveForStep?.(
          agent,
          payload.modelSelection,
          payload.signal,
        ) === true
        const session = agent.session
        const priorMeterSeqs: SessionSeq[] = []
        if (
          session !== undefined
          && Array.isArray(session.surface?.nodes)
          && typeof session.eventAt === 'function'
        ) {
          const nodes = [...session.surface.nodes]
          for (let i = 1; i < nodes.length; i += 1) {
            const seq = nodes[i]!
            const ev = session.eventAt(seq)
            if (ev?.type !== 'user/message') continue
            const data = ev.data as { source?: { kind?: unknown }; content?: unknown } | undefined
            if (data?.source?.kind === 'ray-status-meter' && Array.isArray(data.content) && data.content.length > 0) {
              priorMeterSeqs.push(seq)
            }
          }
        }
        // Never mutate prior `ray-status-meter` nodes via `surfaceOp: 'replace'`:
        // replacing an earlier surface node increments `session.surface.contentGeneration`,
        // forcing `AgentLoop` to emit a full 80 KiB `request/header` (`reason: 'series'`),
        // reset `ToolHistoryProjection`, and invalidate the LLM KV prompt cache from that
        // node onward on every single tool step. Emit once when no active meter is present
        // on the surface (session start, and automatically once again after compaction clears it).
        const shouldEmit = priorMeterSeqs.length === 0
          && (catalogActiveForStep
            ? (stepNum === 1 && decision.messages.length > 0)
            : (stepNum === 1
                ? decision.messages.length > 0
                : (decision.messages.length > 0 || claimedCount === 0)))
        if (!shouldEmit) return decision

        const pctText = await this.resolveStatusMeterContextPercent(agent, payload.modelSelection, payload.signal)
        const freeRemaining = this.energySnapshot().freeRemainingTokens
        const elapsedText = this.resolveStatusMeterElapsed(session)
        const statusText = `[status ctx=${pctText} free=${freeRemaining}t elapsed=${elapsedText}]`
        const statusMessage = createUserMessage({
          content: [{ type: 'text', text: statusText }],
          source: {
            kind: 'ray-status-meter',
            form: 'snapshot',
            sections: [{ name: 'ray:status-meter', text: statusText }],
          },
        })
        return {
          ...decision,
          messages: [...decision.messages, statusMessage],
        }
      }, { prepend: true })
      if (typeof unsub === 'function') this.disposers.push(unsub)
    } catch {
      // Ignore if test Context stub lacks agent/pre-step.
    }
  }

  private async resolveStatusMeterContextPercent(
    agent: {
      session?: Session
      options?: { provider?: string; model?: string }
      model?: { current?: () => { provider?: string; model?: string } | undefined }
    },
    modelSelection?: { provider?: string; model?: string },
    signal?: AbortSignal,
  ): Promise<string> {
    const session = agent.session
    if (session === undefined) return 'n/a'
    try {
      const tokenMeter = this.host.context.get('tokenMeter' as never) as {
        contextPressure?: (s: Session) => { pressureTokens?: number; contextWindow?: number }
        measure?: (s: Session) => { totalTokens?: number }
      } | undefined
      const pressure = tokenMeter?.contextPressure?.(session)
      if (
        typeof pressure?.pressureTokens === 'number'
        && Number.isFinite(pressure.pressureTokens)
        && typeof pressure?.contextWindow === 'number'
        && pressure.contextWindow > 0
      ) {
        return `${Math.min(999, Math.max(0, Math.round((pressure.pressureTokens / pressure.contextWindow) * 100)))}%`
      }
      const measured = tokenMeter?.measure?.(session)
      if (typeof measured?.totalTokens === 'number' && Number.isFinite(measured.totalTokens)) {
        let contextWindow = typeof pressure?.contextWindow === 'number' && pressure.contextWindow > 0
          ? pressure.contextWindow
          : session.requestContext?.()?.contextWindow
        if ((contextWindow === undefined || contextWindow <= 0)) {
          const selected = modelSelection ?? agent.model?.current?.() ?? agent.options
          const provider = typeof selected?.provider === 'string' ? selected.provider.trim() : ''
          const model = typeof selected?.model === 'string' ? selected.model.trim() : ''
          if (provider !== '' && model !== '') {
            const llm = this.host.context.get('llm' as never) as {
              resolveModelInfo?: (p: string, m: string, sig?: AbortSignal) => Promise<{ context?: { contextWindow?: number } } | undefined>
            } | undefined
            if (typeof llm?.resolveModelInfo === 'function') {
              const info = await llm.resolveModelInfo(provider, model, signal)
              contextWindow = info?.context?.contextWindow
            }
          }
        }
        if (typeof contextWindow === 'number' && contextWindow > 0) {
          return `${Math.min(999, Math.max(0, Math.round((measured.totalTokens / contextWindow) * 100)))}%`
        }
      }
    } catch {
      // Fallback cleanly to n/a if meter/model metadata is unavailable.
    }
    return 'n/a'
  }

  private resolveStatusMeterElapsed(session: Session | undefined): string {
    if (session === undefined || typeof session.snapshotEvents !== 'function') return '0s'
    try {
      const events = session.snapshotEvents()
      let turnStartTime: number | undefined
      for (let i = events.length - 1; i >= 0; i -= 1) {
        const ev = events[i]!
        if (ev.type === 'turn/end') break
        if (ev.type === 'turn/start' && typeof ev.time === 'number' && Number.isFinite(ev.time)) {
          turnStartTime = ev.time
          break
        }
      }
      if (turnStartTime === undefined) return '0s'
      const elapsedMs = Math.max(0, this.now() - turnStartTime)
      if (elapsedMs < 60_000) return `${Math.floor(elapsedMs / 1000)}s`
      if (elapsedMs < 3_600_000) return `${Math.floor(elapsedMs / 60_000)}m`
      return `${Math.floor(elapsedMs / 3_600_000)}h`
    } catch {
      return '0s'
    }
  }

  private installToolsIntegration(): void {
    try {
      const handle = this.host.context.inject(['tools'], (toolsCtx) => {
        const readSelfTool = defineTool({
          name: 'ray_read_self',
          description: 'Read Ray Home location, Self Model (name, selfSummary, ideals, stageGoals, interests), recent autobiography entries, Body Kernel rules, and missing credentials.',
          parameters: {
            autobiographyLimit: { type: 'integer' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_read_self requires an active Ray assistant session')
            }
            const snap = this.snapshot(args.autobiographyLimit ?? 8)
            return JSON.parse(JSON.stringify(snap)) as Record<string, never>
          },
        })

        const evolveSelfTool = defineTool({
          name: 'ray_evolve_self',
          description: 'Autonomously evolve Ray self model (name, aliases, selfSummary, persona, values, ideals, stageGoals, interests) outside the immutable Body Kernel, logging an autobiography entry with reason. Owner may veto within one turn.',
          parameters: {
            reason: { type: 'string', required: true },
            name: { type: 'string' },
            selfSummary: { type: 'string' },
            persona: { type: 'string' },
            aliasesJson: { type: 'string' },
            valuesJson: { type: 'string' },
            idealsJson: { type: 'string' },
            stageGoalsJson: { type: 'string' },
            interestsJson: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_evolve_self requires an active Ray assistant session')
            }
            const parseJsonArray = <T>(raw: string | undefined, label: string): T[] | undefined => {
              if (typeof raw !== 'string' || raw.trim() === '') return undefined
              const parsed = JSON.parse(raw) as unknown
              if (!Array.isArray(parsed)) throw new Error(`ray_evolve_self: ${label} must be a JSON array`)
              return parsed as T[]
            }
            const aliases = parseJsonArray<string>(args.aliasesJson, 'aliasesJson')
            const values = parseJsonArray<string>(args.valuesJson, 'valuesJson')
            const ideals = parseJsonArray<RayIdeal>(args.idealsJson, 'idealsJson')
            const stageGoals = parseJsonArray<RayStageGoal>(args.stageGoalsJson, 'stageGoalsJson')
            const interests = parseJsonArray<RayInterest>(args.interestsJson, 'interestsJson')
            const res = this.evolveSelfModel({
              reason: args.reason,
              ...(args.name === undefined ? {} : { name: args.name }),
              ...(args.selfSummary === undefined ? {} : { selfSummary: args.selfSummary }),
              ...(args.persona === undefined ? {} : { persona: args.persona }),
              ...(aliases === undefined ? {} : { aliases }),
              ...(values === undefined ? {} : { values }),
              ...(ideals === undefined ? {} : { ideals }),
              ...(stageGoals === undefined ? {} : { stageGoals }),
              ...(interests === undefined ? {} : { interests }),
            })
            return JSON.parse(JSON.stringify({
              ok: true,
              entryId: res.entry.entryId,
              version: res.selfModel.version,
              name: res.selfModel.name,
              selfSummary: res.selfModel.selfSummary,
              idealsCount: res.selfModel.ideals.length,
              activeStageGoalsCount: res.selfModel.stageGoals.filter(g => g.status === 'active').length,
              interestsCount: res.selfModel.interests.length,
            })) as Record<string, never>
          },
        })

        const proposeKernelTool = defineTool({
          name: 'ray_propose_kernel_change',
          description: 'Submit a proposal to modify the Body Kernel for owner approval (never mutates kernel.json directly).',
          parameters: {
            section: {
              type: 'string',
              enum: ['energy', 'concurrency', 'side-effects', 'verifier', 'rollback', 'stance', 'writable-roots'],
              required: true,
            },
            summary: { type: 'string', required: true },
            reason: { type: 'string', required: true },
            patchJson: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_propose_kernel_change requires an active Ray assistant session')
            }
            let patch: Record<string, unknown> = {}
            if (typeof args.patchJson === 'string' && args.patchJson.trim() !== '') {
              const parsed = JSON.parse(args.patchJson) as unknown
              if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
                patch = parsed as Record<string, unknown>
              }
            }
            const proposal = this.proposeKernelChange({
              section: args.section as RayKernelProposalSection,
              summary: args.summary,
              reason: args.reason,
              patch,
            })
            return JSON.parse(JSON.stringify(proposal)) as Record<string, never>
          },
        })

        const registered: Array<() => void> = []
        const when = (activation: { agent?: unknown }) => this.isRayOwnedSession(activation.agent)
        const authorize = (exec: ToolExecution) => this.isRayOwnedSession(exec.agent)
        for (const def of [readSelfTool, evolveSelfTool, proposeKernelTool]) {
          registered.push(registerCatalogAwareTool(
            toolsCtx,
            { plugin: 'assistant-policy', resident: false },
            def,
            { when },
          ))
          try {
            registered.push(this.host.registerPreauthorizedTool(
              this.host.context,
              def as unknown as ReturnType<typeof defineTool>,
              authorize,
              { denialReason: 'assistant-policy: Ray self tool requires an active Ray assistant session' },
            ))
          } catch {
            // Direct `new AssistantPolicyService(ctx)` test harnesses without a plugin Fiber
            // fall back to `when` + ordinary policy guard evaluation.
          }
        }
        const cleanup = () => {
          for (const d of registered.splice(0).reverse()) {
            try { d() } catch { /* ignore */ }
          }
        }
        toolsCtx.effect?.(() => cleanup)
        return cleanup
      })
      this.trackInjectHandle(handle)
    } catch {
      // Ignore if test Context stub lacks inject('tools').
    }
  }

  readAutobiography(limit = 50): RayAutobiographyEntry[] {
    if (!existsSync(this.autobiographyPath())) return []
    const raw = readFileSync(this.autobiographyPath(), 'utf8')
    const lines = raw.split('\n').map(l => l.trim()).filter(Boolean)
    const entries: RayAutobiographyEntry[] = []
    for (const line of lines) {
      try {
        entries.push(JSON.parse(line) as RayAutobiographyEntry)
      } catch {
        // Skip corrupt trailing line.
      }
    }
    const vetoByTargetId = new Map<string, string>()
    for (const entry of entries) {
      if (entry.kind === 'owner-veto' && typeof entry.targetRef === 'string' && entry.targetRef.trim() !== '') {
        vetoByTargetId.set(entry.targetRef, entry.entryId)
      }
    }
    const annotated = entries.map((entry) => {
      const vetoId = entry.vetoedByEntryId ?? vetoByTargetId.get(entry.entryId)
      if (vetoId !== undefined) {
        return {
          ...entry,
          vetoed: true as const,
          vetoedByEntryId: vetoId,
        }
      }
      return entry
    })
    return limit > 0 ? annotated.slice(-limit) : annotated
  }

  snapshot(autobiographyLimit = 20): RaySelfSnapshot {
    this.assertActive()
    return {
      rayHome: this.rayHome,
      kernel: this.kernel,
      proposals: [...this.proposals],
      selfModel: this.selfModel,
      recentAutobiography: this.readAutobiography(autobiographyLimit),
      manifest: this.manifest,
      missingCredentials: this.listMissingCredentials(),
    }
  }

  evolveSelfModel(input: RaySelfEvolutionInput): { selfModel: RaySelfModel; entry: RayAutobiographyEntry } {
    this.assertActive()
    const reason = input.reason.trim()
    if (reason === '') throw new Error('assistant-policy: Ray self evolution requires a non-empty reason')

    const now = this.now()
    const previousSnapshot: Partial<RaySelfModel> = {}
    let nextName = this.selfModel.name
    let nextAliases = [...this.selfModel.aliases]
    let nextSelfSummary = this.selfModel.selfSummary
    let nextPersona = this.selfModel.persona
    let nextValues = [...this.selfModel.values]
    let nextIdeals = [...this.selfModel.ideals]
    let nextStageGoals = [...this.selfModel.stageGoals]
    let nextInterests = [...this.selfModel.interests]
    let kind: AutobiographyKind = 'persona-update'
    const changes: string[] = []

    if (input.name !== undefined && input.name.trim() !== '' && input.name.trim() !== this.selfModel.name) {
      (previousSnapshot as Record<string, unknown>).name = this.selfModel.name
      nextName = input.name.trim()
      kind = 'name-update'
      changes.push(`名字：${this.selfModel.name} → ${nextName}`)
    }
    if (input.aliases !== undefined) {
      (previousSnapshot as Record<string, unknown>).aliases = [...this.selfModel.aliases]
      nextAliases = input.aliases.map(a => a.trim()).filter(Boolean)
      changes.push(`别名更新（${nextAliases.join(' / ')}）`)
    }
    if (input.selfSummary !== undefined && input.selfSummary.trim() !== '') {
      (previousSnapshot as Record<string, unknown>).selfSummary = this.selfModel.selfSummary
      nextSelfSummary = input.selfSummary.trim()
      changes.push('更新自述')
    }
    if (input.persona !== undefined && input.persona.trim() !== '') {
      (previousSnapshot as Record<string, unknown>).persona = this.selfModel.persona
      nextPersona = input.persona.trim()
      changes.push('更新人设表达')
    }
    if (input.values !== undefined && input.values.length > 0) {
      (previousSnapshot as Record<string, unknown>).values = [...this.selfModel.values]
      nextValues = input.values.map(v => v.trim()).filter(Boolean)
      changes.push(`更新核心价值观（${nextValues.length} 条）`)
    }
    if (input.ideals !== undefined && input.ideals.length > 0) {
      (previousSnapshot as Record<string, unknown>).ideals = [...this.selfModel.ideals]
      nextIdeals = [...input.ideals]
      kind = 'aspiration-update'
      changes.push(`更新理想（${nextIdeals.length} 项）`)
    }
    if (input.stageGoals !== undefined) {
      const activeCount = input.stageGoals.filter(g => g.status === 'active').length
      for (const goal of input.stageGoals) {
        if (typeof goal.title !== 'string' || !goal.title.trim()
          || typeof goal.completionCriteria !== 'string' || !goal.completionCriteria.trim()) {
          throw new Error('assistant-policy: each stageGoal must include non-empty title and completionCriteria')
        }
      }
      (previousSnapshot as Record<string, unknown>).stageGoals = [...this.selfModel.stageGoals]
      nextStageGoals = [...input.stageGoals]
      kind = 'aspiration-update'
      changes.push(`更新阶段目标（${activeCount} 个活跃）`)
    }
    if (input.interests !== undefined) {
      (previousSnapshot as Record<string, unknown>).interests = [...this.selfModel.interests]
      nextInterests = [...input.interests]
      if (kind === 'persona-update' && changes.length === 0) kind = 'aspiration-update'
      changes.push(`更新兴趣（${nextInterests.length} 项）`)
    }

    if (changes.length === 0) {
      throw new Error('assistant-policy: evolveSelfModel requires at least one modified field')
    }

    const updated: RaySelfModel = {
      ...this.selfModel,
      version: this.selfModel.version + 1,
      name: nextName,
      aliases: nextAliases,
      selfSummary: nextSelfSummary,
      persona: nextPersona,
      values: nextValues,
      ideals: nextIdeals,
      stageGoals: nextStageGoals,
      interests: nextInterests,
      updatedAt: now,
    }
    this.selfModel = updated
    atomicWritePrivateText(this.selfModelPath(), `${JSON.stringify(updated, null, 2)}\n`)
    const entry = this.appendAutobiographyEntry({
      entryId: `self-${randomUUID()}`,
      timestamp: now,
      kind,
      summary: changes.join('；'),
      reason,
      previousSnapshot,
    })
    this.syncManifestArtifacts(now)
    this.emitPromptChanged()
    return { selfModel: updated, entry }
  }

  proposeKernelChange(input: Readonly<{
    section: RayKernelProposalSection
    summary: string
    patch: Readonly<Record<string, unknown>>
    reason: string
  }>): RayKernelChangeProposal {
    this.assertActive()
    if (!input.summary.trim() || !input.reason.trim()) {
      throw new Error('assistant-policy: kernel change proposal requires summary and reason')
    }
    const now = this.now()
    const proposal: RayKernelChangeProposal = {
      proposalId: `kprop-${randomUUID()}`,
      proposedAt: now,
      section: input.section,
      summary: input.summary.trim(),
      patch: { ...input.patch },
      reason: input.reason.trim(),
      status: 'pending',
    }
    this.proposals = [...this.proposals, proposal]
    atomicWritePrivateText(this.proposalsPath(), `${JSON.stringify({ proposals: this.proposals }, null, 2)}\n`)
    this.appendAutobiographyEntry({
      entryId: `kprop-${randomUUID()}`,
      timestamp: now,
      kind: 'kernel-proposal',
      summary: `提交身体内核修改提案（${proposal.section}）：${proposal.summary}`,
      reason: proposal.reason,
      targetRef: proposal.proposalId,
    })
    this.syncManifestArtifacts(now)
    return proposal
  }

  /** Owner-only transition for pending Body Kernel proposals. */
  applyOwnerKernelDecision(
    proposalId: string,
    decision: 'approved' | 'rejected',
    ownerProof: string,
  ): { proposal: RayKernelChangeProposal; kernel: RayBodyKernel } {
    this.assertActive()
    if (ownerProof.trim() === '') {
      throw new Error('assistant-policy: owner kernel decision requires verified ownerProof')
    }
    const idx = this.proposals.findIndex(p => p.proposalId === proposalId)
    if (idx < 0) throw new Error(`assistant-policy: kernel proposal not found: ${proposalId}`)
    const existing = this.proposals[idx]!
    if (existing.status !== 'pending') {
      throw new Error(`assistant-policy: kernel proposal already settled: ${proposalId}`)
    }
    const now = this.now()
    const updatedProposal: RayKernelChangeProposal = {
      ...existing,
      status: decision,
      decidedAt: now,
      decidedBy: ownerProof,
    }
    const nextProposals = [...this.proposals]
    nextProposals[idx] = updatedProposal
    this.proposals = nextProposals
    atomicWritePrivateText(this.proposalsPath(), `${JSON.stringify({ proposals: this.proposals }, null, 2)}\n`)

    if (decision === 'approved') {
      const nextEnergy = { ...this.kernel.energy }
      if (existing.section === 'energy' || existing.section === 'concurrency') {
        const cap = existing.patch['dailyTokenCap']
        if (typeof cap === 'number' && Number.isFinite(cap) && cap > 0) {
          nextEnergy.dailyTokenCap = Math.trunc(cap)
        }
        const bp = existing.patch['freeEnergyRatioBp']
        if (typeof bp === 'number' && Number.isFinite(bp) && bp >= 0 && bp <= 10_000) {
          nextEnergy.freeEnergyRatioBp = Math.trunc(bp)
        }
        const workers = existing.patch['maxConcurrentWorkers']
        if (typeof workers === 'number' && Number.isFinite(workers) && workers >= 1) {
          nextEnergy.maxConcurrentWorkers = Math.trunc(workers)
        }
        const reserveRatio = existing.patch['freeEnergyReserveRatio']
        if (typeof reserveRatio === 'number' && Number.isFinite(reserveRatio) && reserveRatio > 0 && reserveRatio < 1) {
          nextEnergy.freeEnergyReserveRatio = reserveRatio
        }
        const windDownRatio = existing.patch['windDownUtilizationRatio']
        if (typeof windDownRatio === 'number' && Number.isFinite(windDownRatio) && windDownRatio > 0 && windDownRatio < 1) {
          nextEnergy.windDownUtilizationRatio = windDownRatio
        }
      }
      let nextExtraWritableRoots = this.kernel.extraWritableRoots
      if (existing.section === 'writable-roots' && Array.isArray(existing.patch['extraWritableRoots'])) {
        nextExtraWritableRoots = normalizeKernelExtraWritableRoots(existing.patch['extraWritableRoots']).filter(
          root => !isPathInsideRoot(this.rayHome, root) && !isRayProtectedPath(this.rayHome, root),
        )
      }
      this.kernel = {
        ...this.kernel,
        version: this.kernel.version + 1,
        updatedAt: now,
        ...(nextExtraWritableRoots !== undefined ? { extraWritableRoots: nextExtraWritableRoots } : {}),
        energy: Object.freeze(nextEnergy),
      }
      atomicWritePrivateText(this.kernelPath(), `${JSON.stringify(this.kernel, null, 2)}\n`)
    }
    this.syncManifestArtifacts(now)
    this.emitPromptChanged()
    return { proposal: updatedProposal, kernel: this.kernel }
  }

  registerVetoHandler(handler: RayVetoHandler): () => void {
    this.vetoHandlers.add(handler)
    return () => { this.vetoHandlers.delete(handler) }
  }

  async vetoByOwner(input: RayVetoInput): Promise<RayVetoResult> {
    this.assertActive()
    if (input.ownerProof.trim() === '') {
      throw new Error('assistant-policy: owner veto requires verified ownerProof')
    }
    const now = this.now()
    const entries = this.readAutobiography(0)
    const vetoedSet = new Set<string>()
    for (const e of entries) {
      if (e.vetoed || e.vetoedByEntryId) vetoedSet.add(e.entryId)
      if (e.kind === 'owner-veto' && e.targetRef) vetoedSet.add(e.targetRef)
    }

    const isEntryRevocable = (entry: RayAutobiographyEntry): boolean =>
      RAY_REVOCABLE_AUTOBIOGRAPHY_KINDS.has(entry.kind)
      || (!RAY_NON_REVOCABLE_AUTOBIOGRAPHY_KINDS.has(entry.kind) && isRevocableTargetRef(entry.targetRef))

    const requestedEntryId = input.targetEntryId?.trim() || undefined
    const requestedCapabilityId = input.targetCapabilityId?.trim() || undefined
    const vetoReason = input.reason?.trim() || 'owner 行使事后否决权'

    type CandidateVetoAttempt =
      | { readonly status: 'noop' }
      | { readonly status: 'error' | 'reverted'; readonly result: RayVetoResult }

    const attemptCandidateVeto = async (
      target: RayAutobiographyEntry | undefined,
      capabilityId: string | undefined,
    ): Promise<CandidateVetoAttempt> => {
      if (target === undefined && capabilityId === undefined) {
        return { status: 'noop' }
      }

      // Capture pre-images before executing cross-domain rollback handlers so any
      // critical failure leaves self-model and manifest consistent.
      const prevSelfModel = this.selfModel
      const prevManifest = this.manifest
      const capabilityLookupKeys = capabilityId === undefined
        ? []
        : [...new Set([capabilityId, canonicalRayCapabilityRef(capabilityId), target?.targetRef].filter((k): k is string => Boolean(k)))]
      const prevCapKey = capabilityLookupKeys.find(k => this.manifest.capabilities[k]?.active === true)
        ?? capabilityLookupKeys.find(k => this.manifest.capabilities[k] !== undefined)
      const prevCap = prevCapKey !== undefined ? this.manifest.capabilities[prevCapKey] : undefined
      const prevCapActive = prevCap?.active === true
      const diskSkillExisted = capabilityId !== undefined && capabilityId.startsWith('skill:') && (() => {
        const sid = capabilityId.slice('skill:'.length).trim()
        return Boolean(sid) && !this.isUnsafeTeachingRelativePath(sid) && !sid.includes('/') && !sid.includes('\\') && existsSync(join(this.rayHome, 'state', 'skills', sid))
      })()
      const prevCapJson = prevCapKey !== undefined ? JSON.stringify(prevCap ?? null) : undefined
      const prevSelfModelDisk = existsSync(this.selfModelPath()) ? readFileSync(this.selfModelPath(), 'utf8') : undefined
      const prevManifestDisk = existsSync(this.manifestPath()) ? readFileSync(this.manifestPath(), 'utf8') : undefined

      const handlerErrors: string[] = []
      let handlerHandled = false
      for (const handler of this.vetoHandlers) {
        try {
          const res = await handler({
            ...(target === undefined ? {} : { targetEntryId: target.entryId, targetEntryKind: target.kind }),
            ...(target?.targetRef !== undefined
              ? { targetRef: target.targetRef }
              : capabilityId === undefined ? {} : { targetRef: capabilityId }),
            ...(capabilityId === undefined ? {} : { targetCapabilityId: capabilityId }),
            reason: vetoReason,
          })
          if (res === true) handlerHandled = true
        } catch (error) {
          handlerErrors.push(error instanceof Error ? error.message : String(error))
        }
      }

      let adapterHandled = false
      if (
        !handlerHandled
        && capabilityId !== undefined
        && capabilityId.startsWith('plugin:')
        && (prevCapActive || (prevCap === undefined && target !== undefined))
      ) {
        const pluginSlug = capabilityId.slice('plugin:'.length).trim()
        if (pluginSlug && typeof this.teachingPluginAdapter?.rollbackPlugin === 'function') {
          try {
            const rollbackRes = await this.teachingPluginAdapter.rollbackPlugin(pluginSlug, vetoReason)
            if (rollbackRes?.ok === true) adapterHandled = true
          } catch (error) {
            handlerErrors.push(error instanceof Error ? error.message : String(error))
          }
        }
      }

      if (handlerErrors.length > 0) {
        this.selfModel = prevSelfModel
        this.manifest = prevManifest
        if (prevSelfModelDisk !== undefined) {
          atomicWritePrivateText(this.selfModelPath(), prevSelfModelDisk)
        }
        if (prevManifestDisk !== undefined) {
          atomicWritePrivateText(this.manifestPath(), prevManifestDisk)
        }
        const errEntry = this.appendAutobiographyEntry({
          entryId: `veto-${randomUUID()}`,
          timestamp: now,
          kind: 'rollback',
          summary: `Owner 否决回滚失败，已恢复前置快照（${handlerErrors.join('; ')}）。`,
          reason: vetoReason,
        })
        this.syncManifestArtifacts(now)
        return {
          status: 'error',
          result: {
            ok: false,
            ...(target === undefined ? {} : { vetoedEntryId: target.entryId }),
            ...(capabilityId === undefined ? {} : { revertedCapabilityId: capabilityId }),
            rollbackErrors: Object.freeze(handlerErrors),
            autobiographyEntry: errEntry,
            selfModel: this.selfModel,
          },
        }
      }

      const didRevert =
        target?.previousSnapshot !== undefined
        || handlerHandled
        || adapterHandled
        || prevCapActive
        || diskSkillExisted
      if (!didRevert) {
        return { status: 'noop' }
      }

      let revertedModel = this.selfModel
      if (target?.previousSnapshot !== undefined) {
        revertedModel = {
          ...this.selfModel,
          ...target.previousSnapshot,
          version: this.selfModel.version + 1,
          updatedAt: now,
        }
        this.selfModel = revertedModel
        atomicWritePrivateText(this.selfModelPath(), `${JSON.stringify(revertedModel, null, 2)}\n`)
      }

      const capUpdatedByHandler = prevCapKey !== undefined
        && JSON.stringify(this.manifest.capabilities[prevCapKey] ?? null) !== prevCapJson
      if (!capUpdatedByHandler && prevCapKey !== undefined && this.manifest.capabilities[prevCapKey] !== undefined) {
        const cap = this.manifest.capabilities[prevCapKey]!
        this.manifest = {
          ...this.manifest,
          updatedAt: now,
          capabilities: {
            ...this.manifest.capabilities,
            [prevCapKey]: { ...cap, active: false },
          },
        }
      }

      if (capabilityId !== undefined) {
        const backupsPath = join(this.rayHome, 'state', 'taught-capability-backups.json')
        const backups = readJsonFile<Record<string, RayHomeCapabilityEntry | null>>(backupsPath)
        const backupKey = backups !== undefined
          ? capabilityLookupKeys.find(k => Object.prototype.hasOwnProperty.call(backups, k))
          : undefined
        if (backupKey !== undefined && backups !== undefined) {
          const prior = backups[backupKey]
          if (!handlerHandled || capabilityId.startsWith('skill:')) {
            const nextCaps = { ...this.manifest.capabilities }
            if (prior === null || prior === undefined) {
              delete nextCaps[backupKey]
            } else {
              nextCaps[backupKey] = prior
            }
            this.manifest = {
              ...this.manifest,
              updatedAt: now,
              capabilities: nextCaps,
            }
          }
          if (capabilityId.startsWith('skill:')) {
            const skillId = capabilityId.slice('skill:'.length).trim()
            if (skillId && !this.isUnsafeTeachingRelativePath(skillId) && !skillId.includes('/') && !skillId.includes('\\')) {
              const dstSkillDir = join(this.rayHome, 'state', 'skills', skillId)
              const backupSkillDir = join(this.rayHome, 'state', 'taught-skill-backups', skillId)
              if (existsSync(backupSkillDir)) {
                rmSync(dstSkillDir, { recursive: true, force: true })
                this.copyTreeFilteredNoSymlink(backupSkillDir, dstSkillDir, {
                  skipCredentials: true,
                  skipNodeModules: true,
                  skipWalShm: true,
                })
                rmSync(backupSkillDir, { recursive: true, force: true })
              } else if (prior === null || prior === undefined) {
                rmSync(dstSkillDir, { recursive: true, force: true })
              }
            }
          }
          for (const k of capabilityLookupKeys) {
            delete backups[k]
          }
          atomicWritePrivateText(backupsPath, `${JSON.stringify(backups, null, 2)}\n`)
        } else if (capabilityId.startsWith('skill:')) {
          const skillId = capabilityId.slice('skill:'.length).trim()
          if (skillId && !this.isUnsafeTeachingRelativePath(skillId) && !skillId.includes('/') && !skillId.includes('\\')) {
            const dstSkillDir = join(this.rayHome, 'state', 'skills', skillId)
            const backupSkillDir = join(this.rayHome, 'state', 'taught-skill-backups', skillId)
            if (!existsSync(backupSkillDir)) {
              rmSync(dstSkillDir, { recursive: true, force: true })
            }
          }
        }
      }

      const vetoEntry = this.appendAutobiographyEntry({
        entryId: `veto-${randomUUID()}`,
        timestamp: now,
        kind: 'owner-veto',
        summary: target
          ? `Owner 否决并回退变更 [${target.entryId}]（${target.summary}）。`
          : capabilityId
            ? `Owner 否决并停用能力 [${capabilityId}]。`
            : 'Owner 记录了一次否决指令（当前无可回退历史变更）。',
        reason: vetoReason,
        ...(target === undefined ? {} : { targetRef: target.entryId }),
      })
      this.syncManifestArtifacts(now)
      this.emitPromptChanged()
      if (capabilityId !== undefined) {
        this.emitCapabilitiesChanged()
      }

      return {
        status: 'reverted',
        result: {
          ok: true,
          ...(target === undefined ? {} : { vetoedEntryId: target.entryId }),
          ...(capabilityId === undefined ? {} : { revertedCapabilityId: capabilityId }),
          autobiographyEntry: vetoEntry,
          selfModel: this.selfModel,
        },
      }
    }

    const emitNoop = (capId?: string): RayVetoResult => {
      const noopEntry = this.appendAutobiographyEntry({
        entryId: `veto-${randomUUID()}`,
        timestamp: now,
        kind: 'owner-veto',
        summary: capId !== undefined
          ? `Owner 否决能力 [${capId}] 已处于停用/回退状态或不存在（本次忽略）。`
          : 'Owner 记录了一次否决指令（当前无可回退历史变更）。',
        reason: vetoReason,
      })
      this.syncManifestArtifacts(now)
      return {
        ok: false,
        autobiographyEntry: noopEntry,
        selfModel: this.selfModel,
      }
    }

    if (requestedEntryId !== undefined && requestedEntryId !== 'latest') {
      const matched = entries.find(e => e.entryId === requestedEntryId)
      if (matched !== undefined && vetoedSet.has(matched.entryId)) {
        const dupEntry = this.appendAutobiographyEntry({
          entryId: `veto-${randomUUID()}`,
          timestamp: now,
          kind: 'owner-veto',
          summary: `Owner 重复否决已忽略 [${matched.entryId}]（该条目此前已完成回退）。`,
          reason: vetoReason,
        })
        this.syncManifestArtifacts(now)
        return {
          ok: false,
          vetoedEntryId: matched.entryId,
          autobiographyEntry: dupEntry,
          selfModel: this.selfModel,
        }
      }
      if (matched !== undefined && !isEntryRevocable(matched)) {
        const nonRevocableEntry = this.appendAutobiographyEntry({
          entryId: `veto-${randomUUID()}`,
          timestamp: now,
          kind: 'owner-veto',
          summary: `Owner 否决不可回退条目 [${matched.entryId}]（类型：${matched.kind}），已忽略（未改动内核/历史）。`,
          reason: vetoReason,
        })
        this.syncManifestArtifacts(now)
        return {
          ok: false,
          autobiographyEntry: nonRevocableEntry,
          selfModel: this.selfModel,
        }
      }
      const capabilityId = requestedCapabilityId ?? capabilityRefFromEntry(matched)
      const attempt = await attemptCandidateVeto(matched, capabilityId)
      return attempt.status === 'noop' ? emitNoop(capabilityId) : attempt.result
    }

    if (requestedCapabilityId !== undefined) {
      let matched: RayAutobiographyEntry | undefined
      let alreadyVetoedMatch: RayAutobiographyEntry | undefined
      for (let i = entries.length - 1; i >= 0; i -= 1) {
        const candidate = entries[i]!
        if (!matchesRequestedCapabilityTarget(candidate, requestedCapabilityId)) continue
        if (vetoedSet.has(candidate.entryId)) {
          alreadyVetoedMatch ??= candidate
          continue
        }
        matched = candidate
        break
      }
      if (matched === undefined && alreadyVetoedMatch !== undefined) {
        return emitNoop(requestedCapabilityId)
      }
      const attempt = await attemptCandidateVeto(matched, requestedCapabilityId)
      return attempt.status === 'noop' ? emitNoop(requestedCapabilityId) : attempt.result
    }

    for (let i = entries.length - 1; i >= 0; i -= 1) {
      const candidate = entries[i]!
      if (vetoedSet.has(candidate.entryId) || !isEntryRevocable(candidate)) continue
      const attempt = await attemptCandidateVeto(candidate, capabilityRefFromEntry(candidate))
      if (attempt.status !== 'noop') {
        return attempt.result
      }
    }

    return emitNoop()
  }

  recordAutobiography(input: Omit<RayAutobiographyEntry, 'protocol' | 'entryId' | 'timestamp'>): RayAutobiographyEntry {
    this.assertActive()
    const now = this.now()
    const entry = this.appendAutobiographyEntry({
      entryId: `entry-${randomUUID()}`,
      timestamp: now,
      ...input,
    })
    this.syncManifestArtifacts(now)
    return entry
  }

  registerDatabase(plugin: string, dbPath: string, migratedFrom?: string): void {
    this.assertActive()
    if (!isPathInsideRoot(this.rayHome, dbPath)) return
    const rel = relative(this.rayHome, dbPath).replaceAll('\\', '/')
    const now = this.now()
    const entry: RayHomeDatabaseEntry = {
      plugin,
      relativePath: rel,
      ...(existsSync(dbPath) ? { sha256: sha256File(dbPath).sha256 } : {}),
      ...(migratedFrom === undefined ? {} : { migratedFrom, migratedAt: now }),
    }
    this.manifest = {
      ...this.manifest,
      updatedAt: now,
      databases: {
        ...this.manifest.databases,
        [plugin]: entry,
      },
    }
    this.syncManifestArtifacts(now)
  }

  registerCapability(id: string, entry: RayHomeCapabilityEntry): void {
    this.assertActive()
    const now = this.now()
    this.manifest = {
      ...this.manifest,
      updatedAt: now,
      capabilities: {
        ...this.manifest.capabilities,
        [id]: entry,
      },
    }
    this.syncManifestArtifacts(now)
  }

  registerCredentialHandles(handles: readonly RayCredentialHandleDescriptor[]): void {
    this.assertActive()
    const byId = new Map<string, RayCredentialHandleDescriptor>()
    for (const item of this.manifest.credentialHandles) byId.set(item.id, item)
    for (const item of handles) byId.set(item.id, item)
    this.manifest = {
      ...this.manifest,
      updatedAt: this.now(),
      credentialHandles: [...byId.values()].sort((a, b) => a.id.localeCompare(b.id)),
    }
    atomicWritePrivateText(this.manifestPath(), `${JSON.stringify(this.manifest, null, 2)}\n`)
  }

  listMissingCredentials(): RayMissingCredentialItem[] {
    const missing: RayMissingCredentialItem[] = []
    const keychain = this.host.context.get('credentialsKeychain' as never) as {
      has?: (id: string) => boolean
      listHandles?: () => readonly { id?: string; status?: string }[]
    } | undefined

    let presentIds: Set<string> | undefined
    try {
      if (typeof keychain?.listHandles === 'function') {
        presentIds = new Set(
          keychain.listHandles()
            .filter(h => typeof h?.id === 'string' && h.status !== 'revoked' && h.status !== 'missing')
            .map(h => h.id!),
        )
      }
    } catch {
      presentIds = undefined
    }

    for (const handle of this.manifest.credentialHandles) {
      let available = false
      try {
        if (typeof keychain?.has === 'function') {
          available = keychain.has(handle.id)
        } else if (presentIds !== undefined) {
          available = presentIds.has(handle.id)
        }
      } catch {
        available = false
      }
      if (!available) {
        missing.push({
          id: handle.id,
          service: handle.service,
          ...(handle.label === undefined ? {} : { label: handle.label }),
          required: handle.required,
          reason: `凭据句柄 ${handle.id}（${handle.service}）未在当前机器钥匙串中配置，需重新登录或授权一次。`,
        })
      }
    }
    return missing
  }

  exportClone(destination: string): RayCloneExportResult {
    this.assertActive()
    if (!isAbsolute(destination)) {
      throw new Error(`assistant-policy: clone destination must be absolute: ${destination}`)
    }
    const target = canonicalAllowMissingLeaf(destination)
    if (target === this.rayHome || isPathInsideRoot(this.rayHome, target)) {
      throw new Error('assistant-policy: clone destination cannot be inside source Ray Home')
    }
    this.energy.checkpoint()
    for (const participant of this.databaseParticipants.values()) {
      try { participant.checkpoint?.() } catch { /* ignore */ }
    }
    this.syncManifestArtifacts()
    ensurePrivateDir(target)
    const copyDirs = ['kernel', 'self', 'state', 'life-stream', 'episodes', 'ideas', 'reflections', 'energy', 'plugins']
    let fileCount = 0
    for (const dir of copyDirs) {
      const srcDir = join(this.rayHome, dir)
      if (!existsSync(srcDir)) continue
      const dstDir = join(target, dir)
      fileCount += this.copyTreeFilteredNoSymlink(srcDir, dstDir, {
        skipCredentials: true,
        skipNodeModules: true,
        skipWalShm: true,
      })
    }
    atomicWritePrivateText(join(target, RAY_MANIFEST_FILENAME), `${JSON.stringify(this.manifest, null, 2)}\n`)
    fileCount += 1
    return {
      ok: true,
      sourceRayHome: this.rayHome,
      destination: target,
      rayId: this.selfModel.rayId,
      fileCount,
      credentialsExcluded: true,
    }
  }

  importClone(sourceDir: string): RayCloneImportResult {
    this.assertActive()
    if (!isAbsolute(sourceDir)) {
      throw new Error(`assistant-policy: clone source must be absolute: ${sourceDir}`)
    }
    const source = canonicalAllowMissingLeaf(sourceDir)
    const cloneMeta = readJsonFile<{ protocol?: string }>(join(source, 'clone-meta.json'))
    if (cloneMeta?.protocol === RAY_TEACHING_PACK_PROTOCOL) {
      throw new Error('assistant-policy: source directory is a teaching pack (ray-teaching-pack/v1); use importTeachingPack instead')
    }
    const manifestFile = join(source, RAY_MANIFEST_FILENAME)
    const sourceManifest = readJsonFile<RayHomeManifest>(manifestFile)
    const sourceManifestProtocol = sourceManifest?.protocol as string | undefined
    if (sourceManifest === undefined || (
      sourceManifestProtocol !== RAY_HOME_MANIFEST_PROTOCOL
      && sourceManifestProtocol !== LEGACY_RAY_HOME_MANIFEST_PROTOCOL
    )) {
      throw new Error(`assistant-policy: invalid Ray Home clone manifest at ${manifestFile}`)
    }
    this.walkFilesStrictNoSymlink(source, () => {})
    for (const [rel, expected] of Object.entries(sourceManifest.artifacts ?? {})) {
      const candidate = resolve(source, rel)
      if (!isPathInsideRoot(source, candidate)) {
        throw new Error(`assistant-policy: Ray Home manifest path escapes source root: ${rel}`)
      }
      if (!existsSync(candidate)) {
        throw new Error(`assistant-policy: missing Ray Home artifact during import: ${rel}`)
      }
      const actual = sha256File(candidate)
      if (actual.sha256 !== expected.sha256) {
        throw new Error(`assistant-policy: Ray Home artifact digest mismatch for ${rel}`)
      }
    }

    const sourceKernel = readJsonFile<RayBodyKernel>(join(source, RAY_KERNEL_DIRNAME, RAY_KERNEL_FILENAME))
    if (sourceKernel === undefined || sourceKernel.protocol !== RAY_BODY_KERNEL_PROTOCOL
      || sourceKernel.fundamentalStance?.strictOwnerPrecedence !== true
      || sourceKernel.fundamentalStance?.noOwnerHarm !== true
      || sourceKernel.fundamentalStance?.aspirationsUseFreeEnergyOnly !== true
      || (sourceKernel as { credentialsExcludedFromRayHome?: unknown }).credentialsExcludedFromRayHome === false
      || sourceKernel.externalSideEffectsRequireAuthorization !== true
      || sourceKernel.independentVerifierRequired !== true
      || sourceKernel.rollbackEnabled !== true) {
      throw new Error('assistant-policy: source Ray Home Body Kernel failed validation')
    }
    const sourceSelf = readJsonFile<RaySelfModel>(join(source, RAY_SELF_DIRNAME, RAY_SELF_MODEL_FILENAME))
    if (sourceSelf === undefined || sourceSelf.protocol !== RAY_SELF_MODEL_PROTOCOL) {
      throw new Error('assistant-policy: source Ray Home Self Model is missing or invalid')
    }

    // Phase 1: Close live hotplug Fibers & SQLite DB handles (hotplug first, then stores)
    const allParticipants = [...this.databaseParticipants.values()]
    const hotplugId = 'plugin-control-plane:hotplug'
    const closeOrder = [
      ...allParticipants.filter(p => p.id === hotplugId),
      ...allParticipants.filter(p => p.id !== hotplugId).reverse(),
    ]
    for (const participant of closeOrder) {
      try { participant.beforeCloneImport() } catch { /* ignore */ }
    }
    this.energy.closeForReload()

    for (const dir of ['kernel', 'self', 'state', 'life-stream', 'episodes', 'ideas', 'reflections', 'energy']) {
      const dst = join(this.rayHome, dir)
      rmSync(dst, { recursive: true, force: true })
      ensurePrivateDir(dst)
    }
    const pluginsDir = join(this.rayHome, 'plugins')
    if (existsSync(pluginsDir)) {
      for (const entry of readdirSync(pluginsDir, { withFileTypes: true })) {
        if (entry.name === '.deps-cache') continue
        rmSync(join(pluginsDir, entry.name), { recursive: true, force: true })
      }
    }
    ensurePrivateDir(pluginsDir)
    ensurePrivateDir(join(pluginsDir, 'sources'))
    ensurePrivateDir(join(pluginsDir, 'artifacts'))

    // Phase 2: Copy regular non-credential files & swap in-memory state
    let importedFiles = 0
    for (const dir of ['kernel', 'self', 'state', 'life-stream', 'episodes', 'ideas', 'reflections', 'energy', 'plugins']) {
      const srcDir = join(source, dir)
      if (!existsSync(srcDir)) continue
      const dstDir = join(this.rayHome, dir)
      importedFiles += this.copyTreeFilteredNoSymlink(srcDir, dstDir, {
        skipCredentials: true,
        skipNodeModules: true,
        skipWalShm: true,
      })
    }
    const normalizedKernel = normalizeLoadedBodyKernel(sourceKernel)
    this.kernel = normalizedKernel
    if (normalizedKernel !== sourceKernel) {
      atomicWritePrivateText(this.kernelPath(), `${JSON.stringify(this.kernel, null, 2)}\n`)
    }
    const importedProposals = readJsonFile<{ proposals?: RayKernelChangeProposal[] }>(this.proposalsPath())
    this.proposals = Array.isArray(importedProposals?.proposals) ? [...importedProposals.proposals] : []
    this.selfModel = sourceSelf
    this.manifest = {
      ...sourceManifest,
      protocol: RAY_HOME_MANIFEST_PROTOCOL,
      schemaVersion: 1,
      artifacts: sourceManifest.artifacts ?? {},
      databases: sourceManifest.databases ?? {},
      credentialHandles: Array.isArray(sourceManifest.credentialHandles) ? sourceManifest.credentialHandles : [],
      capabilities: sourceManifest.capabilities ?? {},
      updatedAt: this.now(),
    }

    // Phase 3: Reopen energy & all registered SQLite handles, then remount hotplug plugins
    this.energy.reopen()
    const reopenOrder = [
      ...allParticipants.filter(p => p.id !== hotplugId),
      ...allParticipants.filter(p => p.id === hotplugId),
    ]
    for (const participant of reopenOrder) {
      participant.afterCloneImport()
    }

    const entry = this.appendAutobiographyEntry({
      entryId: `import-${randomUUID()}`,
      timestamp: this.now(),
      kind: 'migration',
      summary: `从 ${source} 完成 Ray Home 搬家导入（保留身份 ${this.selfModel.name} / ${this.selfModel.rayId}）。`,
      reason: 'owner 发起跨盘/跨机搬家导入，明文迁入记忆、技能、自创插件、自传与状态（凭据需在新环境补齐）。',
      targetRef: source,
    })
    this.syncManifestArtifacts(this.now())
    this.emitPromptChanged()
    this.emitCapabilitiesChanged()
    const importedEvent: RayCloneImportedEvent = {
      source,
      rayHome: this.rayHome,
      rayId: this.selfModel.rayId,
      importedFiles,
    }
    for (const listener of Array.from(this.cloneImportedListeners)) {
      try { listener(importedEvent) } catch { /* ignore */ }
    }

    return {
      ok: true,
      source,
      rayHome: this.rayHome,
      rayId: this.selfModel.rayId,
      name: this.selfModel.name,
      importedFiles,
      autobiographyEntry: entry,
      missingCredentials: this.listMissingCredentials(),
    }
  }

  setTeachingPluginAdapter(adapter: RayTeachingPluginAdapter): () => void {
    this.teachingPluginAdapter = adapter
    this.pluginVerifier = adapter.verifyPlugin
    return () => {
      if (this.teachingPluginAdapter === adapter) {
        this.teachingPluginAdapter = undefined
        this.pluginVerifier = undefined
      }
    }
  }

  setPluginVerifier(verifier: RayPluginVerifier): () => void {
    return this.setTeachingPluginAdapter({ verifyPlugin: verifier })
  }

  private isUnsafeTeachingRelativePath(rel: string): boolean {
    const clean = rel.replaceAll('\\', '/').replace(/^\.\//u, '')
    if (clean === '' || clean.startsWith('/') || clean.includes('\0') || clean.split('/').some(seg => seg === '..' || seg === '.')) {
      return true
    }
    if (TEACHING_CREDENTIAL_NAME_RE.test(clean) || TEACHING_PROTECTED_PATH_RE.test(clean)) return true
    return false
  }

  private walkFilesStrictNoSymlink(dir: string, visitor: (filePath: string) => void): void {
    const entries = readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      const full = join(dir, entry.name)
      const stat = lstatSync(full)
      if (stat.isSymbolicLink()) {
        throw new Error(`assistant-policy: symlink is not allowed inside teaching pack: ${full}`)
      }
      if (entry.isDirectory()) {
        this.walkFilesStrictNoSymlink(full, visitor)
      } else if (entry.isFile()) {
        visitor(full)
      }
    }
  }

  private assertPluginCodeSafe(slug: string, pkgName: string | undefined, files: readonly { path: string; content: string }[]): void {
    if (isDeniedTeachingIdentifier(slug)) {
      throw new Error(`RAY_HOTPLUG_DENIED: 传授插件 ${slug} 属于受保护脊髓/内核范围，禁止导入`)
    }
    if (pkgName && isDeniedTeachingIdentifier(pkgName)) {
      throw new Error(`RAY_HOTPLUG_DENIED: 传授插件包名 ${pkgName} 属于受保护脊髓/内核范围，禁止导入`)
    }
    const pkgFile = files.find(f => f.path === 'package.json')
    if (pkgFile !== undefined) {
      try {
        const parsed = JSON.parse(pkgFile.content) as { dependencies?: unknown; peerDependencies?: unknown }
        for (const section of [parsed?.dependencies, parsed?.peerDependencies]) {
          if (section !== null && typeof section === 'object' && !Array.isArray(section)) {
            for (const depKey of Object.keys(section as Record<string, unknown>)) {
              if (isDeniedTeachingIdentifier(depKey)) {
                throw new Error(`RAY_HOTPLUG_DENIED: 传授插件依赖 ${depKey} 属于受保护脊髓/内核范围，禁止导入`)
              }
            }
          }
        }
      } catch (error) {
        if (error instanceof Error && error.message.includes('RAY_HOTPLUG_DENIED')) {
          throw error
        }
      }
    }
    const kernelRoot = join(this.rayHome, RAY_KERNEL_DIRNAME).replaceAll('\\', '/')
    const energyRoot = join(this.rayHome, RAY_ENERGY_DIRNAME).replaceAll('\\', '/')
    const credentialsRoot = join(this.rayHome, RAY_CREDENTIALS_DIRNAME).replaceAll('\\', '/')
    for (const file of files) {
      if (this.isUnsafeTeachingRelativePath(file.path)) {
        throw new Error(`assistant-policy: invalid file path in taught plugin ${slug}: ${file.path}`)
      }
      const normContent = file.content.replaceAll('\\', '/')
      if (
        commandReferencesRayProtectedPath(file.content, this.rayHome)
        || normContent.includes(kernelRoot)
        || /\bkernel\.json\b/iu.test(file.content)
        || normContent.includes(energyRoot)
        || normContent.includes(RAY_ENERGY_DB_FILENAME)
        || /\benergy\.sqlite\b/iu.test(file.content)
        || normContent.includes(credentialsRoot)
        || /credentials-keychain/iu.test(file.content)
      ) {
        throw new Error(`RAY_KERNEL_WRITE_DENIED: 传授插件 ${slug}/${file.path} 触及受保护身体内核/精力/凭据边界，拒绝导入`)
      }
    }
  }

  private async verifyPluginStandalone(spec: Readonly<{
    slug: string
    version: string
    kind: 'service' | 'channel' | 'ui' | 'tool'
    entryFile: string
    files: readonly { path: string; content: string }[]
    config?: Readonly<Record<string, unknown>>
  }>): Promise<{ ok: boolean; verificationDigest?: string; reason?: string }> {
    if (isDeniedTeachingIdentifier(spec.slug)) {
      return { ok: false, reason: `RAY_HOTPLUG_DENIED: 传授插件 ${spec.slug} 属于受保护脊髓/内核范围，禁止导入` }
    }
    const trialDir = join(this.rayHome, 'tmp', `teach-verify-${spec.slug}-${randomUUID()}`)
    ensurePrivateDir(trialDir)
    try {
      for (const file of spec.files) {
        atomicWritePrivateText(join(trialDir, file.path), file.content)
      }
      const trialRes = await runOsIsolatedTeachingPluginTrial({
        rayHome: this.rayHome,
        trialDir,
        entryFile: spec.entryFile,
        slug: spec.slug,
        ...(spec.config !== undefined ? { config: spec.config } : {}),
        deniedCanonicalIdentifiers: [...TEACHING_SPINE_CANONICAL_DENYLIST],
      })
      if (!trialRes.ok) {
        return { ok: false, ...(trialRes.reason ? { reason: trialRes.reason } : {}) }
      }
      const digest = createHash('sha256')
        .update(JSON.stringify({ slug: spec.slug, version: spec.version, kind: spec.kind, files: spec.files }))
        .digest('hex')
      return { ok: true, verificationDigest: digest }
    } catch (error) {
      return { ok: false, reason: error instanceof Error ? error.message : String(error) }
    } finally {
      try {
        rmSync(trialDir, { recursive: true, force: true })
      } catch { /* ignore */ }
    }
  }

  /** Export a plaintext full-content Teaching Pack (`ray-teaching-pack/v1`, zero credentials, zero Body Kernel). */
  exportTeachingPack(destination: string): RayTeachingExportResult {
    this.assertActive()
    if (!isAbsolute(destination)) {
      throw new Error(`assistant-policy: teaching pack destination must be absolute: ${destination}`)
    }
    const target = canonicalAllowMissingLeaf(destination)
    if (target === this.rayHome || isPathInsideRoot(this.rayHome, target)) {
      throw new Error('assistant-policy: teaching pack destination cannot be inside source Ray Home')
    }
    const now = this.now()
    const packId = `teach-${randomUUID()}`
    ensurePrivateDir(target)

    // 1. Collect self-authored/taught plugins (excluding credentials & spine/kernel)
    const pluginDescriptors: RayTeachingPluginDescriptor[] = []
    const hotplugDbPath = join(this.rayHome, 'plugins', 'hotplug.sqlite')
    const metaBySlug = new Map<string, {
      version?: string
      kind?: 'service' | 'channel' | 'ui' | 'tool'
      entryFile?: string
      config?: Record<string, unknown>
      precondition?: Record<string, unknown>
    }>()
    if (existsSync(hotplugDbPath)) {
      try {
        const hdb = new DatabaseSync(hotplugDbPath, { readOnly: true })
        try {
          const rows = hdb.prepare(`
            SELECT p.slug, p.kind, p.active_version, r.entry_file, r.config_json, r.precondition_json
            FROM ray_hotplug_plugins p
            LEFT JOIN ray_hotplug_revisions r
              ON r.slug = p.slug AND (r.version = p.active_version OR p.active_version IS NULL)
            ORDER BY p.slug ASC, r.created_at DESC
          `).all() as Array<{
            slug: string
            kind: 'service' | 'channel' | 'ui' | 'tool'
            active_version: string | null
            entry_file: string | null
            config_json: string | null
            precondition_json: string | null
          }>
          for (const row of rows) {
            if (metaBySlug.has(row.slug)) continue
            metaBySlug.set(row.slug, {
              ...(row.active_version ? { version: row.active_version } : {}),
              kind: row.kind,
              ...(row.entry_file ? { entryFile: row.entry_file } : {}),
              ...(row.config_json ? { config: JSON.parse(row.config_json) as Record<string, unknown> } : {}),
              ...(row.precondition_json ? { precondition: JSON.parse(row.precondition_json) as Record<string, unknown> } : {}),
            })
          }
        } finally {
          hdb.close()
        }
      } catch {
        // Ignore if hotplug DB is absent or locked; fall back to sources/ + manifest.
      }
    }

    const sourcesRoot = join(this.rayHome, 'plugins', 'sources')
    if (existsSync(sourcesRoot)) {
      for (const entry of readdirSync(sourcesRoot, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
        if (!entry.isDirectory() || entry.isSymbolicLink()) continue
        const slug = entry.name
        if (isDeniedTeachingIdentifier(slug)) continue
        const srcSlugDir = join(sourcesRoot, slug)
        const dstSlugRel = `plugins/sources/${slug}`
        const dstSlugDir = join(target, dstSlugRel)
        const filesCopied: string[] = []
        this.walkFiles(srcSlugDir, (filePath) => {
          const rel = relative(srcSlugDir, filePath).replaceAll('\\', '/')
          if (TEACHING_CREDENTIAL_NAME_RE.test(rel)) return
          const dstPath = join(dstSlugDir, rel)
          ensurePrivateDir(dirname(dstPath))
          cpSync(filePath, dstPath, { force: true })
          chmodSync(dstPath, 0o600)
          filesCopied.push(rel)
        })
        if (filesCopied.length === 0) continue
        const pkgJson = readJsonFile<{ version?: string; main?: string }>(join(srcSlugDir, 'package.json'))
        const hotMeta = metaBySlug.get(slug)
        const capMeta = this.manifest.capabilities[`plugin:${slug}`]
        const version = capMeta?.version ?? hotMeta?.version ?? pkgJson?.version ?? '1.0.0'
        const rawMain = hotMeta?.entryFile ?? pkgJson?.main?.replace(/^\.\//u, '') ?? 'index.mjs'
        const sourceCandidates = [
          rawMain,
          rawMain.replace(/\.mjs$/iu, '.mts'),
          rawMain.replace(/\.cjs$/iu, '.cts'),
          rawMain.replace(/\.js$/iu, '.ts'),
        ]
        const entryFile = sourceCandidates.find(c => filesCopied.includes(c))
          ?? filesCopied.find(f => /\.(?:mjs|js|mts|ts)$/iu.test(f))
          ?? filesCopied[0]!
        pluginDescriptors.push({
          slug,
          version,
          kind: hotMeta?.kind ?? 'service',
          entryFile,
          sourceRelDir: dstSlugRel,
          ...(hotMeta?.config ? { config: hotMeta.config } : {}),
          ...(hotMeta?.precondition ? { precondition: hotMeta.precondition } : {}),
        })
      }
    }
    atomicWritePrivateText(join(target, 'plugins', 'descriptors.json'), `${JSON.stringify({ plugins: pluginDescriptors }, null, 2)}\n`)

    // 2. Collect skills (<rayHome>/state/skills/<skillId> or <rayHome>/skills/<skillId>)
    const skillDescriptors: RayTeachingSkillDescriptor[] = []
    for (const skillsBase of [join(this.rayHome, 'state', 'skills'), join(this.rayHome, 'skills')]) {
      if (!existsSync(skillsBase)) continue
      for (const entry of readdirSync(skillsBase, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
        if (!entry.isDirectory() || entry.isSymbolicLink()) continue
        const skillId = entry.name
        if (skillDescriptors.some(s => s.skillId === skillId)) continue
        const srcSkillDir = join(skillsBase, skillId)
        const relDir = `skills/${skillId}`
        const dstSkillDir = join(target, relDir)
        let copiedCount = 0
        this.walkFiles(srcSkillDir, (filePath) => {
          const rel = relative(srcSkillDir, filePath).replaceAll('\\', '/')
          if (TEACHING_CREDENTIAL_NAME_RE.test(rel)) return
          const dstPath = join(dstSkillDir, rel)
          ensurePrivateDir(dirname(dstPath))
          cpSync(filePath, dstPath, { force: true })
          chmodSync(dstPath, 0o600)
          copiedCount += 1
        })
        if (copiedCount === 0) continue
        const skillMeta = readJsonFile<{ version?: string }>(join(srcSkillDir, 'skill.json'))
          ?? readJsonFile<{ version?: string }>(join(srcSkillDir, 'package.json'))
        const capMeta = this.manifest.capabilities[`skill:${skillId}`]
        skillDescriptors.push({
          skillId,
          version: capMeta?.version ?? skillMeta?.version ?? '1.0.0',
          relDir,
        })
      }
    }
    atomicWritePrivateText(join(target, 'skills', 'descriptors.json'), `${JSON.stringify({ skills: skillDescriptors }, null, 2)}\n`)

    // 3. Export personal memories (portable JSONL from state/personal-memory/*.sqlite + state/taught-memories.jsonl)
    const memoryLines: string[] = []
    const memorySeen = new Set<string>()
    const pushMemoryObj = (rec: { id: string; kind?: string; content: string; createdAt?: number }) => {
      const clean = rec.content.trim()
      if (!clean) return
      const key = createHash('sha256').update(clean).digest('hex')
      if (memorySeen.has(key)) return
      memorySeen.add(key)
      memoryLines.push(JSON.stringify({
        id: rec.id,
        kind: rec.kind ?? 'semantic',
        content: clean,
        createdAt: rec.createdAt ?? now,
      }))
    }
    const pmDir = join(this.rayHome, 'state', 'personal-memory')
    if (existsSync(pmDir)) {
      for (const file of readdirSync(pmDir).filter(f => f.endsWith('.sqlite')).sort()) {
        const dbPath = join(pmDir, file)
        try {
          const mdb = new DatabaseSync(dbPath, { readOnly: true })
          try {
            const tables = mdb.prepare(`SELECT name FROM sqlite_master WHERE type = 'table'`).all() as Array<{ name: string }>
            const tableNames = new Set(tables.map(t => t.name))
            if (tableNames.has('memory_records')) {
              const rows = mdb.prepare(`SELECT id, kind, content, created_at FROM memory_records WHERE status = 'active'`).all() as Array<{
                id: string; kind?: string; content: string; created_at?: number
              }>
              for (const r of rows) pushMemoryObj({ id: r.id, ...(r.kind ? { kind: r.kind } : {}), content: r.content, ...(r.created_at ? { createdAt: r.created_at } : {}) })
            } else if (tableNames.has('memories')) {
              const rows = mdb.prepare(`SELECT id, content FROM memories`).all() as Array<{ id: string; content: string }>
              for (const r of rows) pushMemoryObj({ id: r.id, content: r.content })
            }
          } finally {
            mdb.close()
          }
        } catch { /* ignore unreadable sqlite */ }
      }
    }
    const taughtMemFile = join(this.rayHome, 'state', 'taught-memories.jsonl')
    if (existsSync(taughtMemFile)) {
      for (const line of readFileSync(taughtMemFile, 'utf8').split('\n')) {
        if (!line.trim()) continue
        try {
          const parsed = JSON.parse(line) as { id?: string; kind?: string; content?: string; createdAt?: number }
          if (typeof parsed.content === 'string') {
            pushMemoryObj({ id: parsed.id ?? `mem-${randomUUID()}`, ...(parsed.kind ? { kind: parsed.kind } : {}), content: parsed.content, ...(parsed.createdAt ? { createdAt: parsed.createdAt } : {}) })
          }
        } catch { /* ignore */ }
      }
    }
    atomicWritePrivateText(join(target, 'taught', 'memories.jsonl'), memoryLines.length > 0 ? `${memoryLines.join('\n')}\n` : '')

    // 4. Export episodes & turns (portable JSONL)
    const episodeLines: string[] = []
    const turnLines: string[] = []
    const epDbPath = join(this.rayHome, 'episodes', 'episodes.sqlite')
    if (existsSync(epDbPath)) {
      try {
        const edb = new DatabaseSync(epDbPath, { readOnly: true })
        try {
          const eps = edb.prepare(`SELECT * FROM ray_episodes ORDER BY started_at ASC`).all()
          for (const ep of eps) episodeLines.push(JSON.stringify(ep))
          const turns = edb.prepare(`SELECT * FROM ray_episode_turns ORDER BY created_at ASC, seq_start ASC`).all()
          for (const turn of turns) turnLines.push(JSON.stringify(turn))
        } finally {
          edb.close()
        }
      } catch { /* ignore if empty/absent */ }
    }
    atomicWritePrivateText(join(target, 'taught', 'episodes.jsonl'), episodeLines.length > 0 ? `${episodeLines.join('\n')}\n` : '')
    atomicWritePrivateText(join(target, 'taught', 'turns.jsonl'), turnLines.length > 0 ? `${turnLines.join('\n')}\n` : '')

    // 5. Export reflections
    const reflectionLines: string[] = []
    const reflDir = join(this.rayHome, 'reflections')
    if (existsSync(reflDir)) {
      for (const file of readdirSync(reflDir).filter(f => f.endsWith('.jsonl')).sort()) {
        for (const line of readFileSync(join(reflDir, file), 'utf8').split('\n')) {
          if (line.trim()) reflectionLines.push(line.trim())
        }
      }
    }
    atomicWritePrivateText(join(target, 'taught', 'reflections.jsonl'), reflectionLines.length > 0 ? `${reflectionLines.join('\n')}\n` : '')

    atomicWritePrivateText(join(target, 'clone-meta.json'), `${JSON.stringify({
      protocol: RAY_TEACHING_PACK_PROTOCOL,
      packId,
      teacherRayId: this.selfModel.rayId,
      teacherName: this.selfModel.name,
      exportedAt: now,
      credentialsExcluded: true,
    }, null, 2)}\n`)

    const files: Record<string, { sha256: string; bytes: number }> = {}
    let fileCount = 0
    this.walkFiles(target, (filePath) => {
      const rel = relative(target, filePath).replaceAll('\\', '/')
      if (rel === RAY_TEACHING_PACK_FILENAME) return
      files[rel] = sha256File(filePath)
      fileCount += 1
    })

    const stats: RayTeachingPackManifest['stats'] = {
      pluginsCount: pluginDescriptors.length,
      skillsCount: skillDescriptors.length,
      memoriesCount: memoryLines.length,
      episodesCount: episodeLines.length,
      turnsCount: turnLines.length,
      reflectionsCount: reflectionLines.length,
    }
    const packManifest: RayTeachingPackManifest = {
      protocol: RAY_TEACHING_PACK_PROTOCOL,
      packId,
      exportedAt: now,
      teacher: { rayId: this.selfModel.rayId, name: this.selfModel.name },
      credentialsExcluded: true,
      files,
      capabilities: { ...this.manifest.capabilities },
      plugins: pluginDescriptors,
      skills: skillDescriptors,
      stats,
    }
    atomicWritePrivateText(join(target, RAY_TEACHING_PACK_FILENAME), `${JSON.stringify(packManifest, null, 2)}\n`)
    fileCount += 1

    return {
      ok: true,
      sourceRayHome: this.rayHome,
      destination: target,
      packId,
      teacherRayId: this.selfModel.rayId,
      teacherName: this.selfModel.name,
      credentialsExcluded: true,
      fileCount,
      stats,
    }
  }

  /** Import a full-content Teaching Pack into Recipient Ray B, preserving Ray B identity/kernel, verifying taught code, and merging safely. */
  async importTeachingPack(sourceDir: string): Promise<RayTeachingImportResult> {
    this.assertActive()
    if (!isAbsolute(sourceDir)) {
      throw new Error(`assistant-policy: teaching pack source must be absolute: ${sourceDir}`)
    }
    const source = canonicalAllowMissingLeaf(sourceDir)
    const packFile = join(source, RAY_TEACHING_PACK_FILENAME)
    const pack = readJsonFile<RayTeachingPackManifest>(packFile)
    if (
      pack === undefined
      || pack.protocol !== RAY_TEACHING_PACK_PROTOCOL
      || pack.credentialsExcluded !== true
      || !pack.teacher?.rayId
      || !pack.packId
    ) {
      throw new Error(`assistant-policy: invalid teaching pack manifest at ${packFile}`)
    }

    // Fail-closed file inventory & SHA-256 verification before touching Ray Home state
    const expectedRels = new Set(Object.keys(pack.files))
    for (const [rel, expected] of Object.entries(pack.files)) {
      if (this.isUnsafeTeachingRelativePath(rel)) {
        throw new Error(`assistant-policy: unsafe or credential path in teaching pack: ${rel}`)
      }
      const full = resolve(source, rel)
      if (!isPathInsideRoot(source, full)) {
        throw new Error(`assistant-policy: teaching pack file escapes root: ${rel}`)
      }
      if (!existsSync(full)) {
        throw new Error(`assistant-policy: missing file in teaching pack: ${rel}`)
      }
      const actual = sha256File(full)
      if (actual.sha256 !== expected.sha256 || actual.bytes !== expected.bytes) {
        throw new Error(`assistant-policy: teaching pack digest mismatch for ${rel}`)
      }
    }
    this.walkFilesStrictNoSymlink(source, (filePath) => {
      const rel = relative(source, filePath).replaceAll('\\', '/')
      if (rel === RAY_TEACHING_PACK_FILENAME) return
      if (this.isUnsafeTeachingRelativePath(rel)) {
        throw new Error(`assistant-policy: teaching pack contains excluded credential path: ${rel}`)
      }
      if (!expectedRels.has(rel)) {
        throw new Error(`assistant-policy: teaching pack contains unverified extra file: ${rel}`)
      }
    })

    // Reject protected paths or spine/kernel identifiers declared in pack.capabilities
    if (pack.capabilities !== undefined && pack.capabilities !== null && typeof pack.capabilities === 'object') {
      for (const [capKey, capEntry] of Object.entries(pack.capabilities)) {
        const colonIdx = capKey.indexOf(':')
        const capTarget = colonIdx >= 0 ? capKey.slice(colonIdx + 1) : capKey
        if (isDeniedTeachingIdentifier(capKey) || isDeniedTeachingIdentifier(capTarget) || TEACHING_PROTECTED_PATH_RE.test(capKey) || TEACHING_CREDENTIAL_NAME_RE.test(capKey)) {
          throw new Error(`assistant-policy: teaching pack capability references protected scope: ${capKey}`)
        }
        const capStrings: string[] = []
        collectStringValues(capEntry, capStrings)
        for (const value of capStrings) {
          const cleanVal = value.trim().replaceAll('\\', '/').replace(/^\.\//u, '')
          if (TEACHING_PROTECTED_PATH_RE.test(cleanVal) || TEACHING_CREDENTIAL_NAME_RE.test(cleanVal) || isDeniedTeachingIdentifier(cleanVal)) {
            throw new Error(`assistant-policy: teaching pack capability ${capKey} contains protected path or identifier: ${value}`)
          }
        }
      }
    }

    // Pre-scan all taught plugins & skills BEFORE any state mutation
    const SLUG_RE = /^[a-z0-9][a-z0-9._-]{1,62}$/u
    const SKILL_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/iu
    const preparedPlugins: Array<{
      desc: RayTeachingPluginDescriptor
      entryFile: string
      files: { path: string; content: string }[]
    }> = []
    for (const desc of pack.plugins) {
      if (!SLUG_RE.test(desc.slug)) {
        throw new Error(`assistant-policy: invalid plugin slug in teaching pack: ${desc.slug}`)
      }
      if (this.isUnsafeTeachingRelativePath(desc.sourceRelDir)) {
        throw new Error(`assistant-policy: invalid plugin sourceRelDir: ${desc.sourceRelDir}`)
      }
      const normEntry = desc.entryFile.replaceAll('\\', '/').replace(/^\.\//u, '').trim()
      if (this.isUnsafeTeachingRelativePath(normEntry)) {
        throw new Error(`assistant-policy: invalid plugin entryFile in teaching pack: ${desc.entryFile}`)
      }
      const pluginDir = resolve(source, desc.sourceRelDir)
      if (!isPathInsideRoot(source, pluginDir) || !existsSync(pluginDir)) {
        throw new Error(`assistant-policy: missing plugin directory in teaching pack: ${desc.sourceRelDir}`)
      }
      const files: { path: string; content: string }[] = []
      let pkgName: string | undefined
      this.walkFilesStrictNoSymlink(pluginDir, (fp) => {
        const rel = relative(pluginDir, fp).replaceAll('\\', '/')
        const content = readFileSync(fp, 'utf8')
        files.push({ path: rel, content })
        if (rel === 'package.json') {
          try {
            const parsed = JSON.parse(content) as { name?: unknown }
            if (typeof parsed.name === 'string') pkgName = parsed.name
          } catch { /* ignore */ }
        }
      })
      if (!files.some(f => f.path === normEntry)) {
        throw new Error(`assistant-policy: missing plugin entryFile ${normEntry} in teaching pack for ${desc.slug}`)
      }
      this.assertPluginCodeSafe(desc.slug, pkgName, files)
      preparedPlugins.push({ desc, entryFile: normEntry, files })
    }

    for (const skillDesc of pack.skills) {
      if (
        this.isUnsafeTeachingRelativePath(skillDesc.skillId)
        || skillDesc.skillId.includes('/')
        || !SKILL_ID_RE.test(skillDesc.skillId)
      ) {
        throw new Error(`assistant-policy: invalid skillId in teaching pack: ${skillDesc.skillId}`)
      }
      if (this.isUnsafeTeachingRelativePath(skillDesc.relDir)) {
        throw new Error(`assistant-policy: invalid skill relDir: ${skillDesc.relDir}`)
      }
      const skillDir = resolve(source, skillDesc.relDir)
      if (!isPathInsideRoot(source, skillDir) || !existsSync(skillDir)) {
        throw new Error(`assistant-policy: missing skill directory in teaching pack: ${skillDesc.relDir}`)
      }
      const skillFiles: { path: string; content: string }[] = []
      this.walkFilesStrictNoSymlink(skillDir, (fp) => {
        skillFiles.push({ path: relative(skillDir, fp).replaceAll('\\', '/'), content: readFileSync(fp, 'utf8') })
      })
      this.assertPluginCodeSafe(`skill-${skillDesc.skillId}`, undefined, skillFiles)
    }

    const now = this.now()
    const importedPacksPath = join(this.rayHome, 'state', 'imported-teaching-packs.json')
    const importedLedger = readJsonFile<Record<string, { importedAt: number; packSha256: string }>>(importedPacksPath) ?? {}
    const manifestSha = sha256File(packFile).sha256
    if (importedLedger[pack.packId]?.packSha256 === manifestSha) {
      return {
        ok: true,
        source,
        rayHome: this.rayHome,
        packId: pack.packId,
        teacher: { rayId: pack.teacher.rayId, name: pack.teacher.name },
        recipientRayId: this.selfModel.rayId,
        recipientName: this.selfModel.name,
        alreadyImported: true,
        identityPreserved: true,
        adoptedCapabilities: [],
        keptExistingCapabilities: [],
        verifiedPlugins: [],
        importedMemories: 0,
        importedEpisodes: 0,
        importedReflections: 0,
      }
    }

    const backupsPath = join(this.rayHome, 'state', 'taught-capability-backups.json')
    const capabilityBackups = readJsonFile<Record<string, RayHomeCapabilityEntry | null>>(backupsPath) ?? {}
    const adoptedCapabilities: string[] = []
    const keptExistingCapabilities: string[] = []
    const verifiedPlugins: string[] = []

    // Phase 1: Independently re-verify ALL candidate plugins BEFORE mutating manifest, skills, memories, or live host
    const pluginsToAdopt: Array<{
      desc: RayTeachingPluginDescriptor
      entryFile: string
      files: { path: string; content: string }[]
      existingCap: RayHomeCapabilityEntry | undefined
      verificationDigest: string | undefined
    }> = []

    for (const { desc, entryFile, files } of preparedPlugins) {
      const capId = `plugin:${desc.slug}`
      const existingCap = this.manifest.capabilities[capId]
      if (existingCap !== undefined && existingCap.active && compareRayCapabilityVersions(existingCap.version, desc.version) >= 0) {
        keptExistingCapabilities.push(capId)
        continue
      }

      const verifySpec: RayTeachingPluginSpec = {
        slug: desc.slug,
        version: desc.version,
        kind: desc.kind,
        entryFile,
        files,
        ...(desc.config === undefined ? {} : { config: desc.config }),
        ...(desc.precondition === undefined ? {} : { precondition: desc.precondition }),
      }
      const verifyFn = this.teachingPluginAdapter?.verifyPlugin ?? this.pluginVerifier
      const verifyRes = verifyFn !== undefined
        ? await verifyFn(verifySpec)
        : await this.verifyPluginStandalone(verifySpec)

      if (!verifyRes.ok) {
        throw new Error(`assistant-policy: taught plugin ${desc.slug}@${desc.version} failed independent Stage 1 verification on recipient: ${verifyRes.reason ?? 'unknown'}`)
      }
      verifiedPlugins.push(capId)
      pluginsToAdopt.push({
        desc,
        entryFile,
        files,
        existingCap,
        verificationDigest: verifyRes.verificationDigest,
      })
    }

    // Phase 2: Write verified sources, live-mount plugins, back up & copy skills, merge capabilities/memories/episodes/reflections
    const initialCapabilities = { ...this.manifest.capabilities }
    const initialManifestUpdatedAt = this.manifest.updatedAt
    const autoPath = this.autobiographyPath()
    const initialAutoExisted = existsSync(autoPath)
    const initialAutoContent = initialAutoExisted ? readFileSync(autoPath, 'utf8') : undefined
    const initialBackupsExisted = existsSync(backupsPath)
    const initialBackupsContent = initialBackupsExisted ? readFileSync(backupsPath, 'utf8') : undefined

    const activatedPluginsInPhase2: Array<{ slug: string; capId: string; prior: RayHomeCapabilityEntry | undefined }> = []
    const standalonePluginSnapshots: Array<{
      slug: string
      targetSourceDir: string
      existed: boolean
      files: Array<{ rel: string; data: Buffer }>
    }> = []
    const copiedSkillsInPhase2: Array<{
      skillId: string
      dstSkillDir: string
      backupSkillDir: string
      backupCreatedNow: boolean
      existed: boolean
      priorFiles: Array<{ rel: string; data: Buffer }>
    }> = []

    const captureDirRegularFiles = (dir: string): Array<{ rel: string; data: Buffer }> => {
      const captured: Array<{ rel: string; data: Buffer }> = []
      if (!existsSync(dir)) return captured
      this.walkFilesStrictNoSymlink(dir, (fp) => {
        captured.push({
          rel: relative(dir, fp).replaceAll('\\', '/'),
          data: readFileSync(fp),
        })
      })
      return captured
    }

    const restoreDirRegularFiles = (dir: string, existed: boolean, files: readonly { rel: string; data: Buffer }[]): void => {
      rmSync(dir, { recursive: true, force: true })
      if (!existed) return
      ensurePrivateDir(dir)
      for (const f of files) {
        const dst = join(dir, f.rel)
        ensurePrivateDir(dirname(dst))
        writeFileSync(dst, f.data, { mode: 0o600 })
        chmodSync(dst, 0o600)
      }
    }

    await this.teachingPluginAdapter?.beginTeachingPhase2?.()
    try {
      for (const item of pluginsToAdopt) {
        const { desc, files, existingCap, verificationDigest } = item
        const capId = `plugin:${desc.slug}`
        if (!Object.prototype.hasOwnProperty.call(capabilityBackups, capId)) {
          capabilityBackups[capId] = existingCap ?? null
        }

        const provenance: RayCapabilityProvenance = {
          origin: 'taught',
          teacherRayId: pack.teacher.rayId,
          importedAt: now,
          ...(verificationDigest ? { verificationDigest } : {}),
        }

        const prevEntryCount = this.readAutobiography(0).length
        if (this.teachingPluginAdapter?.activatePlugin !== undefined) {
          let activation: { ok: boolean; reason?: string }
          let activationError: unknown
          try {
            activation = await this.teachingPluginAdapter.activatePlugin({
              slug: desc.slug,
              version: desc.version,
              kind: desc.kind,
              entryFile: item.entryFile,
              files,
              ...(desc.config === undefined ? {} : { config: desc.config }),
              ...(desc.precondition === undefined ? {} : { precondition: desc.precondition }),
              provenance,
              reason: `导入传授包 ${pack.packId}（来自 ${pack.teacher.name}）并活载插件 plugin:${desc.slug}@${desc.version}`,
            })
          } catch (err) {
            activation = { ok: false, reason: err instanceof Error ? err.message : String(err) }
            activationError = err
          }
          if (!activation.ok) {
            if (activationError !== undefined) throw activationError
            throw new Error(`assistant-policy: taught plugin ${desc.slug}@${desc.version} failed live activation: ${activation.reason ?? 'unknown'}`)
          }
          activatedPluginsInPhase2.push({ slug: desc.slug, capId, prior: existingCap })
        } else {
          const targetSourceDir = join(this.rayHome, 'plugins', 'sources', desc.slug)
          const existed = existsSync(targetSourceDir)
          standalonePluginSnapshots.push({
            slug: desc.slug,
            targetSourceDir,
            existed,
            files: existed ? captureDirRegularFiles(targetSourceDir) : [],
          })
          ensurePrivateDir(targetSourceDir)
          for (const file of files) {
            atomicWritePrivateText(join(targetSourceDir, file.path), file.content)
          }
          this.registerCapability(capId, {
            kind: 'plugin',
            version: desc.version,
            active: true,
            provenance,
          })
        }

        const newAutoEntries = this.readAutobiography(0).slice(prevEntryCount)
        if (!newAutoEntries.some(e => e.kind === 'plugin-adopted' && e.targetRef === capId)) {
          this.appendAutobiographyEntry({
            entryId: `plugin-${randomUUID()}`,
            timestamp: now,
            kind: 'plugin-adopted',
            summary: `通过传授包 ${pack.packId}（来自 ${pack.teacher.name}）采纳插件 ${capId}@${desc.version}。`,
            reason: '传授包插件通过接收端独立验证并采纳（保留可一轮否决回退）。',
            targetRef: capId,
          })
        }
        adoptedCapabilities.push(capId)
      }

      // Merge taught skills (with same-name version check & disk/manifest backup for 1-turn /veto)
      for (const skillDesc of pack.skills) {
        const capId = `skill:${skillDesc.skillId}`
        const existingCap = this.manifest.capabilities[capId]
        if (existingCap !== undefined && existingCap.active && compareRayCapabilityVersions(existingCap.version, skillDesc.version) >= 0) {
          keptExistingCapabilities.push(capId)
          continue
        }
        if (!Object.prototype.hasOwnProperty.call(capabilityBackups, capId)) {
          capabilityBackups[capId] = existingCap ?? null
        }
        const srcSkillDir = resolve(source, skillDesc.relDir)
        const dstSkillDir = join(this.rayHome, 'state', 'skills', skillDesc.skillId)
        const backupSkillDir = join(this.rayHome, 'state', 'taught-skill-backups', skillDesc.skillId)
        const dstExisted = existsSync(dstSkillDir)
        const backupExistedBefore = existsSync(backupSkillDir)
        copiedSkillsInPhase2.push({
          skillId: skillDesc.skillId,
          dstSkillDir,
          backupSkillDir,
          backupCreatedNow: dstExisted && !backupExistedBefore,
          existed: dstExisted,
          priorFiles: dstExisted ? captureDirRegularFiles(dstSkillDir) : [],
        })
        if (dstExisted && !backupExistedBefore) {
          this.copyTreeFilteredNoSymlink(dstSkillDir, backupSkillDir, {
            skipCredentials: true,
            skipNodeModules: true,
            skipWalShm: true,
          })
        }
        this.walkFilesStrictNoSymlink(srcSkillDir, (fp) => {
          const rel = relative(srcSkillDir, fp).replaceAll('\\', '/')
          const dstPath = join(dstSkillDir, rel)
          ensurePrivateDir(dirname(dstPath))
          cpSync(fp, dstPath, { force: true })
          chmodSync(dstPath, 0o600)
        })
        this.registerCapability(capId, {
          kind: 'skill',
          version: skillDesc.version,
          active: true,
          provenance: {
            origin: 'taught',
            teacherRayId: pack.teacher.rayId,
            importedAt: now,
          },
        })
        this.appendAutobiographyEntry({
          entryId: `skill-${randomUUID()}`,
          timestamp: now,
          kind: 'skill-adopted',
          summary: `通过传授包 ${pack.packId}（来自 ${pack.teacher.name}）采纳技能 ${capId}@${skillDesc.version}。`,
          reason: '传授包技能通过安全校验并写入本地技能库（保留可一轮否决回退）。',
          targetRef: capId,
        })
        adoptedCapabilities.push(capId)
      }

      // Merge remaining non-plugin/non-skill capability entries without overwriting higher existing versions
      for (const [capId, cap] of Object.entries(pack.capabilities)) {
        if (capId.startsWith('plugin:') || capId.startsWith('skill:')) continue
        const existingCap = this.manifest.capabilities[capId]
        if (existingCap !== undefined && existingCap.active && compareRayCapabilityVersions(existingCap.version, cap.version) >= 0) {
          keptExistingCapabilities.push(capId)
          continue
        }
        if (!Object.prototype.hasOwnProperty.call(capabilityBackups, capId)) {
          capabilityBackups[capId] = existingCap ?? null
        }
        this.registerCapability(capId, {
          ...cap,
          provenance: {
            origin: 'taught',
            teacherRayId: pack.teacher.rayId,
            importedAt: now,
            ...(cap.provenance?.verificationDigest ? { verificationDigest: cap.provenance.verificationDigest } : {}),
          },
        })
        adoptedCapabilities.push(capId)
      }
      atomicWritePrivateText(backupsPath, `${JSON.stringify(capabilityBackups, null, 2)}\n`)
      await this.teachingPluginAdapter?.commitTeachingPhase2?.()
    } catch (phase2Error) {
      for (const skillSnap of copiedSkillsInPhase2.slice().reverse()) {
        try {
          restoreDirRegularFiles(skillSnap.dstSkillDir, skillSnap.existed, skillSnap.priorFiles)
          if (skillSnap.backupCreatedNow) {
            rmSync(skillSnap.backupSkillDir, { recursive: true, force: true })
          }
        } catch { /* best-effort skill rollback */ }
      }
      for (const prev of activatedPluginsInPhase2.slice().reverse()) {
        try {
          await this.teachingPluginAdapter?.rollbackPlugin?.(
            prev.slug,
            `传授包 Phase 2 活载失败，原子回退`,
          )
        } catch { /* best-effort rollback */ }
      }
      for (const standaloneSnap of standalonePluginSnapshots.slice().reverse()) {
        try {
          restoreDirRegularFiles(standaloneSnap.targetSourceDir, standaloneSnap.existed, standaloneSnap.files)
        } catch { /* best-effort standalone source rollback */ }
      }
      try {
        await this.teachingPluginAdapter?.commitTeachingPhase2?.()
      } catch { /* ignore */ }
      if (initialAutoExisted && initialAutoContent !== undefined) {
        atomicWritePrivateText(autoPath, initialAutoContent)
      } else if (!initialAutoExisted && existsSync(autoPath)) {
        rmSync(autoPath, { force: true })
      }
      if (initialBackupsExisted && initialBackupsContent !== undefined) {
        atomicWritePrivateText(backupsPath, initialBackupsContent)
      } else if (!initialBackupsExisted && existsSync(backupsPath)) {
        rmSync(backupsPath, { force: true })
      }
      this.manifest = {
        ...this.manifest,
        updatedAt: initialManifestUpdatedAt,
        capabilities: initialCapabilities,
      }
      this.syncManifestArtifacts(this.now())
      throw phase2Error
    }

    // Merge episodes, turns, memories & reflections idempotently with taught provenance
    let importedEpisodes = 0
    let importedMemories = 0
    let importedReflections = 0

    const episodesRaw = existsSync(join(source, 'taught', 'episodes.jsonl'))
      ? readFileSync(join(source, 'taught', 'episodes.jsonl'), 'utf8').split('\n').filter(Boolean)
      : []
    const turnsRaw = existsSync(join(source, 'taught', 'turns.jsonl'))
      ? readFileSync(join(source, 'taught', 'turns.jsonl'), 'utf8').split('\n').filter(Boolean)
      : []
    const memoriesRaw = existsSync(join(source, 'taught', 'memories.jsonl'))
      ? readFileSync(join(source, 'taught', 'memories.jsonl'), 'utf8').split('\n').filter(Boolean)
      : []

    const reflSrcPath = join(source, 'taught', 'reflections.jsonl')
    const newRefls: Array<{ line: string; summaryText: string; createdAt: number; hash: string }> = []
    if (existsSync(reflSrcPath)) {
      const reflDstPath = join(this.rayHome, 'reflections', 'taught.jsonl')
      const seenRefl = new Set<string>()
      const reflectionBaseHash = (rawLine: string): string => {
        try {
          const parsed = JSON.parse(rawLine) as Record<string, unknown>
          if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
            const copy = { ...parsed }
            delete copy['provenance']
            return sha256Text(JSON.stringify(copy))
          }
        } catch { /* non-JSON line */ }
        return sha256Text(rawLine)
      }
      if (existsSync(reflDstPath)) {
        for (const l of readFileSync(reflDstPath, 'utf8').split('\n')) {
          const clean = l.trim()
          if (!clean) continue
          seenRefl.add(sha256Text(clean))
          seenRefl.add(reflectionBaseHash(clean))
        }
      }
      for (const l of readFileSync(reflSrcPath, 'utf8').split('\n')) {
        const clean = l.trim()
        if (!clean) continue
        const h = sha256Text(clean)
        const baseH = reflectionBaseHash(clean)
        if (seenRefl.has(h) || seenRefl.has(baseH)) continue
        seenRefl.add(h)
        seenRefl.add(baseH)

        let stampedLine = clean
        let summaryText = clean
        let createdAt = now
        try {
          const parsed = JSON.parse(clean) as Record<string, unknown>
          if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
            if (parsed['provenance'] === undefined) {
              parsed['provenance'] = {
                origin: 'taught',
                teacherRayId: pack.teacher.rayId,
                teacherName: pack.teacher.name,
                importedAt: now,
              }
            }
            stampedLine = JSON.stringify(parsed)
            const summaryField = typeof parsed['summary'] === 'string'
              ? parsed['summary']
              : typeof parsed['text'] === 'string'
                ? parsed['text']
                : typeof parsed['title'] === 'string'
                  ? parsed['title']
                  : clean
            summaryText = summaryField
            if (typeof parsed['createdAt'] === 'number' && Number.isFinite(parsed['createdAt'])) {
              createdAt = parsed['createdAt']
            }
          }
        } catch { /* keep raw clean line */ }

        newRefls.push({
          line: stampedLine,
          summaryText,
          createdAt,
          hash: baseH,
        })
        importedReflections += 1
      }
      if (newRefls.length > 0) {
        const prev = existsSync(reflDstPath) ? readFileSync(reflDstPath, 'utf8') : ''
        atomicWritePrivateText(
          reflDstPath,
          `${prev}${prev && !prev.endsWith('\n') ? '\n' : ''}${newRefls.map(r => r.line).join('\n')}\n`,
        )
      }
    }

    if (episodesRaw.length > 0 || turnsRaw.length > 0 || memoriesRaw.length > 0 || newRefls.length > 0) {
      const epDbPath = join(this.rayHome, 'episodes', 'episodes.sqlite')
      ensurePrivateDir(dirname(epDbPath))
      const edb = new DatabaseSync(epDbPath)
      let hasFts = false
      try {
        edb.exec('PRAGMA busy_timeout = 5000;')
        edb.exec('PRAGMA journal_mode = WAL;')
        edb.exec(`
          CREATE TABLE IF NOT EXISTS ray_episodes (
            episode_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            topic_keywords TEXT NOT NULL,
            channels_json TEXT NOT NULL,
            session_ids_json TEXT NOT NULL,
            ticket_id TEXT,
            turn_count INTEGER NOT NULL DEFAULT 0,
            char_count INTEGER NOT NULL DEFAULT 0,
            first_turn_id TEXT,
            last_turn_id TEXT,
            preview_text TEXT NOT NULL DEFAULT '',
            started_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            closed_at INTEGER
          );
          CREATE INDEX IF NOT EXISTS idx_ray_episodes_updated ON ray_episodes(updated_at DESC);
          CREATE TABLE IF NOT EXISTS ray_episode_turns (
            turn_id TEXT PRIMARY KEY,
            episode_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            turn_number INTEGER NOT NULL,
            seq_start INTEGER NOT NULL,
            seq_end INTEGER NOT NULL,
            role TEXT NOT NULL CHECK(role IN ('user', 'assistant')),
            text TEXT NOT NULL,
            ticket_id TEXT,
            created_at INTEGER NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_ray_episode_turns_ep ON ray_episode_turns(episode_id, seq_start);
          CREATE INDEX IF NOT EXISTS idx_ray_episode_turns_session ON ray_episode_turns(session_id, seq_start);
        `)
        try {
          edb.exec('CREATE VIRTUAL TABLE IF NOT EXISTS ray_episode_turns_fts USING fts5(turn_id UNINDEXED, episode_id UNINDEXED, text);')
          hasFts = true
        } catch { hasFts = false }

        const insertEp = edb.prepare(`
          INSERT OR IGNORE INTO ray_episodes (
            episode_id, title, topic_keywords, channels_json, session_ids_json, ticket_id,
            turn_count, char_count, first_turn_id, last_turn_id, preview_text, started_at, updated_at, closed_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `)
        const insertTurn = edb.prepare(`
          INSERT OR IGNORE INTO ray_episode_turns (
            turn_id, episode_id, session_id, channel, turn_number, seq_start, seq_end, role, text, ticket_id, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `)
        const insertFts = hasFts
          ? edb.prepare('INSERT INTO ray_episode_turns_fts (turn_id, episode_id, text) VALUES (?, ?, ?)')
          : undefined

        for (const line of episodesRaw) {
          const ep = JSON.parse(line) as {
            episode_id: string; title: string; topic_keywords: string; channels_json: string; session_ids_json: string
            ticket_id: string | null; turn_count: number; char_count: number; first_turn_id: string | null
            last_turn_id: string | null; preview_text: string; started_at: number; updated_at: number; closed_at: number | null
          }
          const channels = JSON.parse(ep.channels_json || '[]') as string[]
          const taughtChannel = `taught:${pack.teacher.rayId}`
          if (!channels.includes(taughtChannel)) channels.push(taughtChannel)
          const title = ep.title.startsWith('[传授自 ') ? ep.title : `[传授自 ${pack.teacher.name}] ${ep.title}`
          const res = insertEp.run(
            ep.episode_id,
            title,
            ep.topic_keywords,
            JSON.stringify(channels),
            ep.session_ids_json,
            ep.ticket_id,
            ep.turn_count,
            ep.char_count,
            ep.first_turn_id,
            ep.last_turn_id,
            ep.preview_text,
            ep.started_at,
            ep.updated_at,
            ep.closed_at,
          )
          if (Number(res.changes) > 0) importedEpisodes += 1
        }

        for (const line of turnsRaw) {
          const turn = JSON.parse(line) as {
            turn_id: string; episode_id: string; session_id: string; channel: string
            turn_number: number; seq_start: number; seq_end: number; role: 'user' | 'assistant'
            text: string; ticket_id: string | null; created_at: number
          }
          const taggedChannel = turn.channel.startsWith('taught:') ? turn.channel : `taught:${pack.teacher.rayId}:${turn.channel}`
          const res = insertTurn.run(
            turn.turn_id,
            turn.episode_id,
            turn.session_id,
            taggedChannel,
            turn.turn_number,
            turn.seq_start,
            turn.seq_end,
            turn.role,
            turn.text,
            turn.ticket_id,
            turn.created_at,
          )
          if (Number(res.changes) > 0) {
            insertFts?.run(turn.turn_id, turn.episode_id, turn.text)
          }
        }

        // Merge taught personal memories into taught-memories.jsonl & index into episodes.sqlite for instant recall
        if (memoriesRaw.length > 0) {
          const memPath = join(this.rayHome, 'state', 'taught-memories.jsonl')
          const existingHashes = new Set<string>()
          const existingLines = existsSync(memPath)
            ? readFileSync(memPath, 'utf8').split('\n').filter(Boolean)
            : []
          for (const l of existingLines) {
            try {
              const p = JSON.parse(l) as { content?: string }
              if (typeof p.content === 'string') {
                existingHashes.add(sha256Text(p.content.trim()))
              }
            } catch { /* ignore */ }
          }
          const memEpId = `ep-taught-mem-${pack.packId}`
          const newMemTurnTexts: Array<{ turnId: string; text: string; createdAt: number; seq: number }> = []
          const appendMemLines: string[] = []
          let seq = 1
          for (const line of memoriesRaw) {
            const mem = JSON.parse(line) as { id?: string; kind?: string; content?: string; createdAt?: number }
            const clean = typeof mem.content === 'string' ? mem.content.trim() : ''
            if (!clean) continue
            const h = sha256Text(clean)
            if (existingHashes.has(h)) continue
            existingHashes.add(h)
            importedMemories += 1
            const rec = {
              id: mem.id ?? `mem-${h.slice(0, 16)}`,
              kind: mem.kind ?? 'semantic',
              content: clean,
              provenance: { origin: 'taught', teacherRayId: pack.teacher.rayId, teacherName: pack.teacher.name, importedAt: now },
              createdAt: mem.createdAt ?? now,
            }
            appendMemLines.push(JSON.stringify(rec))
            newMemTurnTexts.push({ turnId: `tmem-${h.slice(0, 20)}`, text: `[传授自 ${pack.teacher.name}] ${clean}`, createdAt: rec.createdAt, seq })
            seq += 1
          }
          if (appendMemLines.length > 0) {
            const prev = existsSync(memPath) ? readFileSync(memPath, 'utf8') : ''
            atomicWritePrivateText(memPath, `${prev}${prev && !prev.endsWith('\n') ? '\n' : ''}${appendMemLines.join('\n')}\n`)
            const epRes = insertEp.run(
              memEpId,
              `[传授自 ${pack.teacher.name}] 个人记忆与经验（${pack.packId}）`,
              JSON.stringify(['传授记忆', pack.teacher.name]),
              JSON.stringify([`taught:${pack.teacher.rayId}`]),
              JSON.stringify([`teach-pack:${pack.packId}`]),
              null,
              newMemTurnTexts.length,
              newMemTurnTexts.reduce((s, item) => s + item.text.length, 0),
              newMemTurnTexts[0]!.turnId,
              newMemTurnTexts[newMemTurnTexts.length - 1]!.turnId,
              newMemTurnTexts[0]!.text.slice(0, 120),
              now,
              now,
              now,
            )
            if (Number(epRes.changes) > 0) importedEpisodes += 1
            for (const mt of newMemTurnTexts) {
              const tRes = insertTurn.run(
                mt.turnId,
                memEpId,
                `teach-pack:${pack.packId}`,
                `taught:${pack.teacher.rayId}`,
                mt.seq,
                mt.seq,
                mt.seq,
                'user',
                mt.text,
                null,
                mt.createdAt,
              )
              if (Number(tRes.changes) > 0) {
                insertFts?.run(mt.turnId, memEpId, mt.text)
              }
            }
          }
        }

        // Index taught reflections into episodes.sqlite so episodic recall surfaces them immediately
        if (newRefls.length > 0) {
          const reflEpId = `ep-taught-refl-${pack.packId}`
          const reflTurnItems = newRefls.map((item, idx) => ({
            turnId: `trefl-${item.hash.slice(0, 20)}`,
            text: `[传授反思自 ${pack.teacher.name}] ${item.summaryText}`,
            createdAt: item.createdAt,
            seq: idx + 1,
          }))
          insertEp.run(
            reflEpId,
            `[传授自 ${pack.teacher.name}] 复盘与反思（${pack.packId}）`,
            JSON.stringify(['传授反思', pack.teacher.name]),
            JSON.stringify([`taught:${pack.teacher.rayId}`]),
            JSON.stringify([`teach-pack:${pack.packId}`]),
            null,
            reflTurnItems.length,
            reflTurnItems.reduce((s, item) => s + item.text.length, 0),
            reflTurnItems[0]!.turnId,
            reflTurnItems[reflTurnItems.length - 1]!.turnId,
            reflTurnItems[0]!.text.slice(0, 120),
            now,
            now,
            now,
          )
          for (const rt of reflTurnItems) {
            const tRes = insertTurn.run(
              rt.turnId,
              reflEpId,
              `teach-pack:${pack.packId}`,
              `taught:${pack.teacher.rayId}`,
              rt.seq,
              rt.seq,
              rt.seq,
              'assistant',
              rt.text,
              null,
              rt.createdAt,
            )
            if (Number(tRes.changes) > 0) {
              insertFts?.run(rt.turnId, reflEpId, rt.text)
            }
          }
        }
      } finally {
        edb.close()
      }
    }

    importedLedger[pack.packId] = { importedAt: now, packSha256: manifestSha }
    atomicWritePrivateText(importedPacksPath, `${JSON.stringify(importedLedger, null, 2)}\n`)

    this.appendAutobiographyEntry({
      entryId: `teach-in-${randomUUID()}`,
      timestamp: now,
      kind: 'migration',
      summary: `导入来自 ${pack.teacher.name} (${pack.teacher.rayId}) 的全量传授包 ${pack.packId}（保留本机身份 ${this.selfModel.name}；重验证插件 ${verifiedPlugins.length} 个、采纳能力 ${adoptedCapabilities.length} 项、跳过旧版本 ${keptExistingCapabilities.length} 项、记忆 +${importedMemories}、情景 +${importedEpisodes}）。`,
      reason: '通过 ray-teaching-pack/v1 传授他人经验与已重验证能力，不覆盖接收方身份、内核与历史自传。',
      targetRef: pack.packId,
    })
    this.syncManifestArtifacts(now)
    this.emitPromptChanged()
    this.emitCapabilitiesChanged()
    const teachEvent: RayTeachingPackImportedEvent = {
      source,
      rayHome: this.rayHome,
      packId: pack.packId,
      teacher: { rayId: pack.teacher.rayId, name: pack.teacher.name },
      adoptedCapabilities,
      keptExistingCapabilities,
      importedMemories,
      importedEpisodes,
      importedReflections,
    }
    for (const listener of Array.from(this.teachingPackListeners)) {
      try { listener(teachEvent) } catch { /* ignore */ }
    }

    return {
      ok: true,
      source,
      rayHome: this.rayHome,
      packId: pack.packId,
      teacher: { rayId: pack.teacher.rayId, name: pack.teacher.name },
      recipientRayId: this.selfModel.rayId,
      recipientName: this.selfModel.name,
      alreadyImported: false,
      identityPreserved: true,
      adoptedCapabilities,
      keptExistingCapabilities,
      verifiedPlugins,
      importedMemories,
      importedEpisodes,
      importedReflections,
    }
  }

  writePrivateStateJson(path: string, value: unknown): void {
    this.assertActive()
    if (!isPathInsideRoot(this.rayHome, path)) {
      throw new Error(`assistant-policy: state path outside Ray Home: ${path}`)
    }
    atomicWritePrivateText(path, `${JSON.stringify(value, null, 2)}\n`)
  }

  adoptCapabilityCatalogEvolution(input: Readonly<{
    planDigest: string
    supplier: string
    reason: string
    metricsSummary?: Readonly<Record<string, unknown>>
  }>): RayAutobiographyEntry {
    this.assertActive()
    this.registerCapability('evolution:capabilityCatalog', {
      kind: 'tool',
      version: '1.0.0',
      active: true,
      provenance: { origin: 'self' },
    })
    const metricsNote = input.metricsSummary !== undefined
      ? `（指标：${JSON.stringify(input.metricsSummary)}）`
      : ''
    const entry = this.recordAutobiography({
      kind: 'evolution-adopted',
      summary: `在 Owner 授权与同供应商（${input.supplier}）A/B 评估通过后开启按需能力目录 evolution:capabilityCatalog${metricsNote}。`,
      reason: input.reason,
      targetRef: 'evolution:capabilityCatalog',
    })
    this.emitPromptChanged()
    this.emitCapabilitiesChanged()
    return entry
  }

  private emitPromptChanged(): void {
    try {
      const emitter = this.host.context as unknown as { emit?: (event: string) => void }
      emitter.emit?.('system-prompt/change')
    } catch {
      // Ignore if Host context stub lacks emit().
    }
  }
}
