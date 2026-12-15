import { createHash, randomBytes, randomUUID } from 'node:crypto'
import {
  chmodSync,
  closeSync,
  constants as fsConstants,
  existsSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  readdirSync,
  realpathSync,
  renameSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { createRequire } from 'node:module'
import { basename, dirname, isAbsolute, join, posix, resolve } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { types as utilTypes } from 'node:util'
import { Context, Service, symbols } from '@deepseek-ai/cordis'
import { defineTool, type ToolExecution } from '@deepseek-ai/dsh-tools'
import {
  collectHotplugArtifactDependencies,
  commandReferencesRayProtectedPath,
  compareRayCapabilityVersions,
  computeDeclaredPermissionsDigest,
  computeHotplugAcceptanceContractDigest,
  computeHotplugDependenciesDigest,
  isPathInsideRoot,
  isProtectedHotplugHostService,
  normalizeDeclaredPermissions,
  normalizeHotplugAcceptanceContract,
  PROTECTED_CANONICAL_HOST_ONLY_SERVICES,
  RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
  RAY_HOTPLUG_AST_GATE_VERSION,
  RAY_HOTPLUG_HOST_APIS,
  registerCatalogAwareTool,
  validateHotplugAdmissionReceipt,
  verifyHotplugAdmissionReceipt,
  type RayCapabilityProvenance,
  type RayHomeCapabilityEntry,
  type RayHotplugAcceptanceContract,
  type RayHotplugAdmissionReceipt,
  type RayHotplugDeclaredPermissions,
  type RayHotplugHostApi,
  type RayHotplugResolvedDepRecord,
  type RayPluginScopedState,
} from '@dsh-ray/assistant-growth-contract'
import { resolveUnifiedDenyPaths, runIsolatedSubprocess, type IsolatedSubprocessResult } from '@dsh-ray/assistant-isolation'
import type { AssistantPolicyService, RayHomeRuntime } from '@dsh-ray/assistant-policy'
import { createRayPluginScopedState } from './ray-plugin-state.js'
import {
  compilePluginFiles,
  computeDirectoryFilesDigest,
  inspectPluginAstSafety,
  isProtectedSpineOrKernelId,
  materializeArtifactNodeModules,
  resolveArtifactEntryPath,
  resolvePluginDependencies,
  resolveStageEntryFile,
  toSourceEntryFileCandidates,
  validateArtifactNodeModules,
  type ResolvedPluginDep,
} from './ray-hotplug-compiler.js'

const CORDIS_INACTIVE_EPOCH = '__INACTIVE__'
const FIBER_LOADING = 1
const FIBER_ACTIVE = 2
const FIBER_FAILED = 3
const FIBER_DISPOSED = 4
const MAX_STAGE1_IPC_JSON_BYTES = 4 * 1024 * 1024

function atomicWriteHostJsonNoFollow(dir: string, filename: string, value: unknown): void {
  const tmpPath = join(dir, `.tmp.${randomUUID()}.${filename}`)
  const finalPath = join(dir, filename)
  const fd = openSync(
    tmpPath,
    fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_NOFOLLOW,
    0o600,
  )
  try {
    writeFileSync(fd, JSON.stringify(value), 'utf8')
  } finally {
    closeSync(fd)
  }
  renameSync(tmpPath, finalPath)
}

type ReadStage1IpcJsonResult =
  | { exists: false }
  | { exists: true; valid: true; value: unknown }
  | { exists: true; valid: false; reason: string }

function readRegularJsonNoFollow(filePath: string): ReadStage1IpcJsonResult {
  let st: ReturnType<typeof lstatSync>
  try {
    st = lstatSync(filePath)
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code === 'ENOENT') {
      return { exists: false }
    }
    return {
      exists: true,
      valid: false,
      reason: `Stage 1 IPC lstat failed (${basename(filePath)}): ${err instanceof Error ? err.message : String(err)}`,
    }
  }
  if (st.isSymbolicLink()) {
    return { exists: true, valid: false, reason: `Stage 1 IPC symlink tampering detected: ${basename(filePath)}` }
  }
  if (!st.isFile()) {
    return { exists: true, valid: false, reason: `Stage 1 IPC non-regular file detected: ${basename(filePath)}` }
  }
  let fd: number
  try {
    fd = openSync(filePath, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW)
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code === 'ENOENT') {
      return { exists: false }
    }
    return {
      exists: true,
      valid: false,
      reason: `Stage 1 IPC open failed (${basename(filePath)}): ${err instanceof Error ? err.message : String(err)}`,
    }
  }
  try {
    const fst = fstatSync(fd)
    if (!fst.isFile()) {
      return { exists: true, valid: false, reason: `Stage 1 IPC non-regular file detected: ${basename(filePath)}` }
    }
    if (fst.size > MAX_STAGE1_IPC_JSON_BYTES) {
      return { exists: true, valid: false, reason: `Stage 1 IPC file exceeds size limit: ${basename(filePath)}` }
    }
    const raw = readFileSync(fd, 'utf8')
    return { exists: true, valid: true, value: JSON.parse(raw) }
  } catch (err) {
    return {
      exists: true,
      valid: false,
      reason: `Stage 1 IPC invalid JSON (${basename(filePath)}): ${err instanceof Error ? err.message : String(err)}`,
    }
  } finally {
    closeSync(fd)
  }
}

const SLUG_RE = /^[a-z0-9][a-z0-9._-]{1,62}$/u
const SEMVER_OR_REV_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/u
const CREDENTIAL_CONTENT_RE = /credentials-keychain|\.key\b|\.pem\b/iu
const PROTECTED_ENERGY_RE = /(?:^|[/\\])energy(?:[/\\]energy\.sqlite)?\b|\benergy\.sqlite\b/iu

/** Spine & kernel packages that must never be self-authored or hot-replaced in live Ray Hosts. */
export const RAY_SPINE_AND_KERNEL_PLUGIN_DENYLIST: readonly string[] = Object.freeze([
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

export type RayStatefulPluginKind = 'service' | 'channel' | 'ui' | 'tool'

export type RayStatefulPluginStatus =
  | 'staged'
  | 'trial_verified'
  | 'observing'
  | 'active'
  | 'rolled_back'
  | 'rejected'
  | 'quarantined'

export interface RayHotplugPluginFile {
  readonly path: string
  readonly content: string
}

export interface RayHotplugPrecondition {
  readonly requiredServices?: readonly string[]
  readonly iffNote?: string
}

export interface RayHotplugStageInput {
  readonly slug: string
  readonly version: string
  readonly kind: RayStatefulPluginKind
  readonly entryFile?: string
  readonly files: readonly RayHotplugPluginFile[]
  readonly config?: Readonly<Record<string, unknown>>
  readonly precondition?: RayHotplugPrecondition
  readonly permissions?: Partial<RayHotplugDeclaredPermissions>
  readonly reason?: string
  readonly _unsafeSkipAstGateForSandboxTestOnly?: boolean
  readonly trialSetup?: (trialCtx: Context) => void | Promise<void>
  readonly independentVerify?: (
    trialCtx: Context,
    info: Readonly<{ mod: Record<string, unknown>; registeredTools: readonly string[] }>,
  ) => boolean | { ok: boolean; reason?: string } | Promise<boolean | { ok: boolean; reason?: string }>
}

export interface RayHotplugRevisionRecord {
  readonly revisionId: string
  readonly slug: string
  readonly version: string
  readonly kind: RayStatefulPluginKind
  readonly entryFile: string
  readonly sourceDir: string
  readonly artifactDir: string
  readonly artifactDigest: string
  readonly verificationDigest?: string
  readonly dependenciesDigest?: string
  readonly permissions?: RayHotplugDeclaredPermissions
  readonly permissionsDigest?: string
  readonly astGateDigest?: string
  readonly acceptanceContractDigest?: string
  readonly admissionReceipt?: RayHotplugAdmissionReceipt
  readonly quarantineReason?: string
  readonly status: RayStatefulPluginStatus
  readonly config: Readonly<Record<string, unknown>>
  readonly precondition: RayHotplugPrecondition
  readonly rollbackReason?: string
  readonly createdAt: number
  readonly updatedAt: number
}

export interface RayHotplugPluginSummary {
  readonly slug: string
  readonly kind: RayStatefulPluginKind
  readonly activeVersion?: string
  readonly activeArtifactDigest?: string
  readonly previousVersion?: string
  readonly previousArtifactDigest?: string
  readonly status: RayStatefulPluginStatus
  readonly quarantineReason?: string
  readonly provenance?: Readonly<RayCapabilityProvenance>
  readonly precondition: RayHotplugPrecondition
  readonly liveMounted: boolean
  readonly updatedAt: number
}

export interface RayHotplugStageResult {
  readonly ok: boolean
  readonly reason?: string
  readonly revision?: RayHotplugRevisionRecord
  readonly registeredTrialTools: readonly string[]
  readonly trialFiberDisposed: boolean
}

export interface RayHotplugPromoteInput {
  readonly slug: string
  readonly version?: string
  readonly reason?: string
  readonly provenance?: Readonly<RayCapabilityProvenance>
  readonly observationProbe?: (hostCtx: Context) => boolean | { ok: boolean; reason?: string } | Promise<boolean | { ok: boolean; reason?: string }>
}

export interface RayHotplugPromoteResult {
  readonly ok: boolean
  readonly promoted: boolean
  readonly rolledBack?: boolean
  readonly restoredVersion?: string
  readonly reason?: string
  readonly revision?: RayHotplugRevisionRecord
}

export interface RayHotplugRollbackResult {
  readonly ok: boolean
  readonly slug: string
  readonly disposedVersion?: string
  readonly restoredVersion?: string
  readonly liveFiberDisposed: boolean
  readonly reason: string
}

interface LiveMountHandle {
  readonly revisionId: string
  readonly slug: string
  readonly version: string
  readonly kind: RayStatefulPluginKind
  readonly entryFile: string
  readonly artifactDir: string
  readonly artifactDigest: string
  readonly config: Readonly<Record<string, unknown>>
  readonly fiber: { state: number; dispose: () => Promise<void>; inertia?: Promise<void> }
}

interface RevisionRow {
  revision_id: string
  slug: string
  version: string
  kind: RayStatefulPluginKind
  entry_file: string
  source_dir: string
  artifact_dir: string
  artifact_digest: string
  verification_digest: string | null
  dependencies_json?: string | null
  dependencies_digest?: string | null
  permissions_json?: string | null
  permissions_digest?: string | null
  ast_gate_digest?: string | null
  acceptance_contract_digest?: string | null
  admission_receipt_json?: string | null
  quarantine_reason?: string | null
  status: RayStatefulPluginStatus
  config_json: string
  precondition_json: string
  provenance_json?: string | null
  source_snapshot_json?: string | null
  rollback_reason: string | null
  created_at: number
  updated_at: number
}

interface PluginRow {
  slug: string
  kind: RayStatefulPluginKind
  active_version: string | null
  active_artifact_digest: string | null
  previous_version: string | null
  previous_artifact_digest: string | null
  status: RayStatefulPluginStatus
  quarantine_reason?: string | null
  provenance_json: string | null
  previous_provenance_json?: string | null
  precondition_json: string
  updated_at: number
}

interface TeachingPhase2Snapshot {
  readonly slug: string
  readonly sourceDirExisted: boolean
  readonly sourceFiles: readonly { rel: string; data: Buffer }[]
  readonly artifactsSlugDirExisted: boolean
  readonly existingArtifactEntries: ReadonlySet<string>
  readonly pluginRow: PluginRow | undefined
  readonly revisionRows: readonly RevisionRow[]
  readonly wasLiveMounted: boolean
}

function sha256Text(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`
  if (value !== null && typeof value === 'object') {
    return `{${Object.entries(value as Record<string, unknown>)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v)}`)
      .join(',')}}`
  }
  return JSON.stringify(value)
}

function ensurePrivateDir(dirPath: string): void {
  if (existsSync(dirPath)) {
    const stat = lstatSync(dirPath)
    if (stat.isSymbolicLink() || !stat.isDirectory()) {
      throw new Error(`plugin-control-plane: unsafe Ray plugin directory: ${dirPath}`)
    }
    return
  }
  mkdirSync(dirPath, { recursive: true, mode: 0o700 })
  chmodSync(dirPath, 0o700)
}

function atomicWritePrivateText(filePath: string, content: string): void {
  const dir = dirname(filePath)
  ensurePrivateDir(dir)
  if (existsSync(filePath)) {
    const stat = lstatSync(filePath)
    if (stat.isSymbolicLink() || !stat.isFile()) {
      throw new Error(`plugin-control-plane: unsafe Ray plugin file: ${filePath}`)
    }
  }
  const tmpPath = join(dir, `.tmp.${process.pid}.${randomUUID()}`)
  writeFileSync(tmpPath, content, { encoding: 'utf8', mode: 0o600, flag: 'wx' })
  chmodSync(tmpPath, 0o600)
  try {
    renameSync(tmpPath, filePath)
  } catch (error) {
    try { unlinkSync(tmpPath) } catch { /* ignore */ }
    throw error
  }
}

function normalizeRelativeFilePath(raw: string): string {
  const cleaned = raw.replaceAll('\\', '/').trim()
  if (
    cleaned === ''
    || cleaned.startsWith('/')
    || cleaned.includes('\0')
    || cleaned.includes('\r')
    || cleaned.includes('\n')
    || isAbsolute(cleaned)
  ) {
    throw new Error(`plugin-control-plane: unsafe relative plugin path: ${raw}`)
  }
  const norm = posix.normalize(cleaned)
  if (norm === '.' || norm === '..' || norm.startsWith('../') || norm.includes('/../')) {
    throw new Error(`plugin-control-plane: plugin path escapes package root: ${raw}`)
  }
  return norm
}

function inspectPluginSourceSafety(
  slug: string,
  rayHome: string,
  files: readonly RayHotplugPluginFile[],
): string | undefined {
  if (isProtectedSpineOrKernelId(slug)) {
    return `RAY_HOTPLUG_DENIED: ${slug} 属于身体内核或脊髓核心插件（${RAY_SPINE_AND_KERNEL_PLUGIN_DENYLIST.join(', ')}），禁止自创作或活进程热替换。`
  }

  const kernelRoot = join(rayHome, 'kernel').replaceAll('\\', '/')
  const energyRoot = join(rayHome, 'energy').replaceAll('\\', '/')
  const credentialsRoot = join(rayHome, 'credentials').replaceAll('\\', '/')
  const pluginStateRoot = join(rayHome, 'state', 'plugins').replaceAll('\\', '/')
  for (const file of files) {
    const text = file.content
    if (commandReferencesRayProtectedPath(text, rayHome)) {
      return `RAY_KERNEL_WRITE_DENIED: 插件文件 ${file.path} 引用了受保护身体内核/精力/凭据路径，拒绝装载。`
    }
    const normText = text.replaceAll('\\', '/')
    if (normText.includes(kernelRoot) || /\bkernel\.json\b/iu.test(text)) {
      return `RAY_KERNEL_WRITE_DENIED: 插件文件 ${file.path} 试图访问 kernel.json，拒绝装载。`
    }
    if (normText.includes(energyRoot) || PROTECTED_ENERGY_RE.test(text)) {
      return `RAY_KERNEL_WRITE_DENIED: 插件文件 ${file.path} 试图直接读写受保护精力账本，拒绝装载。`
    }
    if (normText.includes(credentialsRoot) || CREDENTIAL_CONTENT_RE.test(text) || /hotplug-admission\.ed25519\.key/iu.test(text)) {
      return `RAY_HOTPLUG_DENIED: 插件文件 ${file.path} 包含凭据目录或验签密钥访问特征，拒绝自创插件读取凭据。`
    }
    if (normText.includes(pluginStateRoot) || /(?:^|['"`/\\])state\/plugins(?:\/|['"`]|$)/iu.test(normText)) {
      return `RAY_HOTPLUG_DENIED: 插件文件 ${file.path} 禁止直接引用 state/plugins 路径，请使用受控 ctx.rayPluginState API。`
    }
    try {
      const pkg = file.path === 'package.json' ? JSON.parse(text) as { name?: unknown } : undefined
      if (typeof pkg?.name === 'string' && isProtectedSpineOrKernelId(pkg.name)) {
        return `RAY_HOTPLUG_DENIED: 包名 ${pkg.name} 属于脊髓/内核受保护包，拒绝仿冒。`
      }
    } catch {
      // Malformed package.json will be rejected at module stage anyway.
    }
  }
  return undefined
}

async function settleFiber(fiber: { inertia?: Promise<void> }): Promise<void> {
  if (fiber.inertia !== undefined) {
    await fiber.inertia
  }
  await Promise.resolve(fiber as unknown as PromiseLike<unknown>).catch(() => undefined)
}

function rowToRevision(row: RevisionRow): RayHotplugRevisionRecord {
  let permissions: RayHotplugDeclaredPermissions | undefined
  if (typeof row.permissions_json === 'string' && row.permissions_json !== '') {
    try {
      permissions = normalizeDeclaredPermissions(JSON.parse(row.permissions_json))
    } catch { /* ignore malformed historical JSON */ }
  }
  let admissionReceipt: RayHotplugAdmissionReceipt | undefined
  if (typeof row.admission_receipt_json === 'string' && row.admission_receipt_json !== '') {
    try {
      admissionReceipt = validateHotplugAdmissionReceipt(JSON.parse(row.admission_receipt_json))
    } catch { /* ignore malformed historical JSON */ }
  }
  return {
    revisionId: row.revision_id,
    slug: row.slug,
    version: row.version,
    kind: row.kind,
    entryFile: row.entry_file,
    sourceDir: row.source_dir,
    artifactDir: row.artifact_dir,
    artifactDigest: row.artifact_digest,
    ...(row.verification_digest === null ? {} : { verificationDigest: row.verification_digest }),
    ...(row.dependencies_digest == null ? {} : { dependenciesDigest: row.dependencies_digest }),
    ...(permissions === undefined ? {} : { permissions }),
    ...(row.permissions_digest == null ? {} : { permissionsDigest: row.permissions_digest }),
    ...(row.ast_gate_digest == null ? {} : { astGateDigest: row.ast_gate_digest }),
    ...(row.acceptance_contract_digest == null ? {} : { acceptanceContractDigest: row.acceptance_contract_digest }),
    ...(admissionReceipt === undefined ? {} : { admissionReceipt }),
    ...(row.quarantine_reason == null ? {} : { quarantineReason: row.quarantine_reason }),
    status: row.status,
    config: JSON.parse(row.config_json) as Record<string, unknown>,
    precondition: JSON.parse(row.precondition_json) as RayHotplugPrecondition,
    ...(row.rollback_reason === null ? {} : { rollbackReason: row.rollback_reason }),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

const HOST_API_NAME_SET = new Set<string>(RAY_HOTPLUG_HOST_APIS)
const CORDIS_SAFE_CTX_MEMBERS = new Set<string>(['baseUrl', 'config'])
const CORDIS_EVENT_METHOD_NAMES = new Set<string>([
  'on', 'once', 'off', 'emit', 'serial', 'parallel', 'bail', 'waterfall',
])
const CORDIS_BUILTIN_SERVICE_NAMES = new Set<string>([
  'logger', 'events', 'reflect', 'registry', 'fiber', 'root', 'runtime', 'caller', 'scope',
])
const FORBIDDEN_EXTEND_META_KEYS = new Set<string>([
  'fiber', 'root', 'runtime', 'caller', 'scope', 'reflect', 'events', 'registry', 'logger',
  'get', 'provide', 'inject', 'plugin', 'extend', 'isolate', 'intercept', 'has',
  'effect', 'set', 'accessor', 'mixin', 'tools', 'subprocess', 'shell', 'rayPluginState', 'prototype', 'then',
  'on', 'once', 'off', 'emit', 'serial', 'parallel', 'bail', 'waterfall',
])
const RESERVED_PROVIDE_KEYS = new Set<string>([
  '__proto__', 'constructor', 'prototype', 'then',
])
const BLOCKED_SERVICE_MEMBER_NAMES = new Set<string>([
  'ctx', 'fiber', 'reflect', 'registry', 'events', 'root', 'runtime', 'caller', 'scope',
])
const BLOCKED_CORDIS_SYMBOLS = new Set<symbol>([
  symbols.root,
  symbols.shadow,
  symbols.caller,
  symbols.receiver,
  symbols.original,
  symbols.tracker,
  symbols.effect,
  symbols.metadata,
  symbols.initHooks,
  symbols.checkProto,
  symbols.filter,
  symbols.extend,
  symbols.resolveIntercept,
  symbols.mergeIntercept,
  symbols.init,
  symbols.check,
  symbols.invoke,
  symbols.isolate,
  symbols.intercept,
])
const CORDIS_IS_SYMBOL = Symbol.for('cordis.is')
const ALLOWED_SCOPED_CTX_SYMBOLS = new Set<symbol>([
  CORDIS_IS_SYMBOL,
  symbols.isolate,
  symbols.intercept,
  Symbol.toStringTag,
  Symbol.for('nodejs.util.inspect.custom'),
])
const SCOPED_CTX_EXPOSED_KEYS = new Set<string>([
  ...CORDIS_SAFE_CTX_MEMBERS,
  ...CORDIS_EVENT_METHOD_NAMES,
  'root', 'reflect', 'provide', 'get', 'inject', 'plugin', 'extend', 'isolate', 'intercept', 'has', 'logger',
])

function assertMutableTrackerAndShadow(
  value: unknown,
  slug: string,
  serviceName?: string,
): void {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) {
    return
  }
  const label = serviceName ? `service ${serviceName}` : 'plugin instance'
  const trackerDesc = Object.getOwnPropertyDescriptor(value, symbols.tracker)
  if (trackerDesc !== undefined && !trackerDesc.configurable && (!trackerDesc.writable || 'get' in trackerDesc)) {
    throw new Error(`RAY_HOTPLUG_DENIED: plugin ${slug} cannot expose ${label} with immutable cordis.tracker`)
  }
  const shadowDesc = Object.getOwnPropertyDescriptor(value, symbols.shadow)
  if (shadowDesc !== undefined && !shadowDesc.configurable && (!shadowDesc.writable || 'get' in shadowDesc)) {
    throw new Error(`RAY_HOTPLUG_DENIED: plugin ${slug} cannot expose ${label} with immutable cordis.shadow`)
  }
}

const wrappedServiceProxies = new WeakMap<object, boolean>()
const scopedContextProxies = new WeakSet<object>()
const scopedContextRawMap = new WeakMap<object, Context>()
const SAFE_BUILTIN_PROTOS = new Set<object>([
  Date.prototype,
  RegExp.prototype,
  Error.prototype,
  TypeError.prototype,
  RangeError.prototype,
  SyntaxError.prototype,
  Buffer.prototype,
  Uint8Array.prototype,
  ArrayBuffer.prototype,
])

function hasOwnCordisTrapProp(value: object): boolean {
  return Object.hasOwn(value, symbols.tracker)
    || Object.hasOwn(value, symbols.shadow)
    || Object.hasOwn(value, symbols.filter)
    || Object.hasOwn(value, symbols.caller)
    || Object.hasOwn(value, symbols.original)
}

function isSafeUntamperedPromise(value: object): boolean {
  return utilTypes.isPromise(value)
    && !utilTypes.isProxy(value)
    && Object.getPrototypeOf(value) === Promise.prototype
    && !hasOwnCordisTrapProp(value)
}

function isSafeUntamperedBuiltin(value: object): boolean {
  if (utilTypes.isProxy(value)) return false
  const proto = Object.getPrototypeOf(value)
  if (proto === null || !SAFE_BUILTIN_PROTOS.has(proto) || hasOwnCordisTrapProp(value)) {
    return false
  }
  return utilTypes.isDate(value)
    || utilTypes.isRegExp(value)
    || utilTypes.isNativeError(value)
    || utilTypes.isTypedArray(value)
    || utilTypes.isArrayBuffer(value)
}

function wrapProvidedHotplugService(
  value: unknown,
  serviceName: string,
  slug: string,
  subCache = new WeakMap<object, unknown>(),
  filterCtxWrapper?: (hookCtx: Context) => Context,
): unknown {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) {
    return value
  }
  const existingFilterState = wrappedServiceProxies.get(value as object)
  if (existingFilterState !== undefined && (filterCtxWrapper === undefined || existingFilterState)) {
    return value
  }
  const existing = subCache.get(value as object)
  if (existing !== undefined) {
    return existing
  }
  assertMutableTrackerAndShadow(value, slug, serviceName)

  const boundMethodCache = new WeakMap<(...args: unknown[]) => unknown, (...args: unknown[]) => unknown>()
  const wrapFilterFn = (fn: (...args: unknown[]) => unknown): ((...args: unknown[]) => unknown) =>
    new Proxy(fn, {
      apply(fnTarget, _thisArg, args) {
        const safeArgs = args.length > 0 && Context.is(args[0])
          ? [filterCtxWrapper!(args[0] as Context), ...args.slice(1)]
          : args
        return Reflect.apply(fnTarget, value as object, safeArgs)
      },
    })
  const sanitizeReturned = (res: unknown): unknown => {
    if (res === value) return proxy
    if (res === null || (typeof res !== 'object' && typeof res !== 'function')) {
      return res
    }
    if (scopedContextProxies.has(res as object)) {
      return res
    }
    if (res instanceof Context) {
      return filterCtxWrapper ? filterCtxWrapper(res) : undefined
    }
    if (typeof res === 'object') {
      if (isSafeUntamperedPromise(res)) {
        return (res as Promise<unknown>).then(sanitizeReturned)
      }
      if (isSafeUntamperedBuiltin(res)) {
        return res
      }
    }
    return wrapProvidedHotplugService(res, `${serviceName}.sub`, slug, subCache, filterCtxWrapper)
  }
  const wrapMethod = (fn: (...args: unknown[]) => unknown, useProxyThis = false): ((...args: unknown[]) => unknown) => {
    if (useProxyThis) {
      return new Proxy(fn, {
        apply(fnTarget, _thisArg, args) {
          const res = Reflect.apply(fnTarget, proxy as object, args)
          return sanitizeReturned(res)
        },
      })
    }
    let bound = boundMethodCache.get(fn)
    if (bound === undefined) {
      bound = new Proxy(fn, {
        apply(fnTarget, _thisArg, args) {
          const res = Reflect.apply(fnTarget, value as object, args)
          return sanitizeReturned(res)
        },
      })
      boundMethodCache.set(fn, bound)
    }
    return bound
  }

  const surrogate: Record<string | symbol, unknown> = Array.isArray(value)
    ? ([] as unknown as Record<string | symbol, unknown>)
    : typeof value === 'function'
      ? ((() => undefined) as unknown as Record<string | symbol, unknown>)
      : {}

  const proxy: unknown = new Proxy(surrogate, {
    get(_surrogate, prop) {
      if (prop === symbols.tracker || prop === symbols.shadow) {
        return undefined
      }
      if (Array.isArray(value) && prop === Symbol.iterator) {
        return function* () {
          for (let i = 0; i < value.length; i += 1) {
            yield sanitizeReturned(value[i])
          }
        }
      }
      const val = Reflect.get(value as object, prop, value as object)
      if (prop === symbols.filter && filterCtxWrapper !== undefined) {
        return typeof val === 'function'
          ? wrapFilterFn(val as (...args: unknown[]) => unknown)
          : sanitizeReturned(val)
      }
      if (prop === 'constructor') {
        return val
      }
      if (val === value) {
        return proxy
      }
      if (typeof val === 'function') {
        const useProxyThis = Array.isArray(value)
          && (Array.prototype as unknown as Record<string | symbol, unknown>)[prop] === val
        return wrapMethod(val as (...args: unknown[]) => unknown, useProxyThis)
      }
      return sanitizeReturned(val)
    },
    has(_surrogate, prop) {
      if (prop === symbols.tracker || prop === symbols.shadow) {
        return false
      }
      return Reflect.has(value as object, prop)
    },
    ownKeys() {
      return Reflect.ownKeys(value as object).filter(k => k !== symbols.tracker && k !== symbols.shadow)
    },
    getOwnPropertyDescriptor(_surrogate, prop) {
      if (prop === symbols.tracker || prop === symbols.shadow) {
        return undefined
      }
      const desc = Reflect.getOwnPropertyDescriptor(value as object, prop)
      if (!desc) return undefined
      const surrogateDesc = Reflect.getOwnPropertyDescriptor(surrogate, prop)
      const configurable = !(surrogateDesc && !surrogateDesc.configurable)
      const writable = surrogateDesc && !surrogateDesc.configurable
        ? surrogateDesc.writable === true
        : desc.writable === true
      if ('get' in desc || 'set' in desc) {
        const rawGet = desc.get
        return {
          configurable,
          enumerable: desc.enumerable === true,
          ...(rawGet
            ? {
                get: () => {
                  const raw = rawGet.call(value)
                  if (prop === symbols.filter && filterCtxWrapper !== undefined) {
                    return typeof raw === 'function'
                      ? wrapFilterFn(raw as (...args: unknown[]) => unknown)
                      : sanitizeReturned(raw)
                  }
                  return sanitizeReturned(raw)
                },
              }
            : {}),
          ...(desc.set ? { set: desc.set.bind(value) } : {}),
        }
      }
      const rawPropVal = desc.value
      let safeVal: unknown
      if (prop === symbols.filter && filterCtxWrapper !== undefined) {
        safeVal = typeof rawPropVal === 'function'
          ? wrapFilterFn(rawPropVal as (...args: unknown[]) => unknown)
          : sanitizeReturned(rawPropVal)
      } else if (prop === 'constructor') {
        safeVal = rawPropVal
      } else if (typeof rawPropVal === 'function') {
        const useProxyThis = Array.isArray(value)
          && (Array.prototype as unknown as Record<string | symbol, unknown>)[prop] === rawPropVal
        safeVal = wrapMethod(rawPropVal as (...args: unknown[]) => unknown, useProxyThis)
      } else {
        safeVal = sanitizeReturned(rawPropVal)
      }
      return {
        configurable,
        enumerable: desc.enumerable === true,
        writable,
        value: safeVal,
      }
    },
    getPrototypeOf() {
      return Reflect.getPrototypeOf(value as object)
    },
    set(_surrogate, prop, newVal) {
      if (prop === symbols.tracker || prop === symbols.shadow) {
        return false
      }
      return Reflect.set(value as object, prop, newVal, value as object)
    },
    defineProperty(_surrogate, prop, desc) {
      if (prop === symbols.tracker || prop === symbols.shadow) {
        return false
      }
      return Reflect.defineProperty(value as object, prop, desc)
    },
    deleteProperty(_surrogate, prop) {
      if (prop === symbols.tracker || prop === symbols.shadow) {
        return false
      }
      return Reflect.deleteProperty(value as object, prop)
    },
    setPrototypeOf() {
      return false
    },
    apply(_surrogate, _thisArg, args) {
      if (typeof value !== 'function') {
        throw new TypeError(`Service ${serviceName} is not callable`)
      }
      const res = Reflect.apply(value as (...a: unknown[]) => unknown, value as object, args)
      return sanitizeReturned(res)
    },
  })
  wrappedServiceProxies.set(proxy as object, filterCtxWrapper !== undefined)
  subCache.set(value as object, proxy)
  return proxy
}

function wrapScopedFiberHandle(rawFiber: unknown): unknown {
  if (rawFiber === null || rawFiber === undefined || (typeof rawFiber !== 'object' && typeof rawFiber !== 'function')) {
    return rawFiber
  }
  const fiberObj = rawFiber as {
    then?: (onFulfilled?: unknown, onRejected?: unknown) => Promise<unknown>
    await?: () => Promise<unknown>
    dispose?: () => unknown
    state?: unknown
    uid?: unknown
  }
  const makeProxy = (includeThen: boolean): unknown => {
    const allowedKeys = includeThen
      ? ['then', 'dispose', 'await', 'state', 'uid']
      : ['dispose', 'await', 'state', 'uid']
    const isAllowedKey = (prop: string | symbol): boolean =>
      typeof prop === 'string' && allowedKeys.includes(prop)
    const readMember = (prop: string | symbol): unknown => {
      if (prop === 'then' && includeThen) {
        return (onFulfilled?: unknown, onRejected?: unknown) =>
          Promise.resolve(fiberObj).then(() => settledHandle).then(
            onFulfilled as ((v: unknown) => unknown) | undefined,
            onRejected as ((r: unknown) => unknown) | undefined,
          )
      }
      if (prop === 'await') {
        return () => Promise.resolve(typeof fiberObj.await === 'function' ? fiberObj.await() : fiberObj).then(() => settledHandle)
      }
      if (prop === 'dispose') {
        return typeof fiberObj.dispose === 'function' ? () => fiberObj.dispose!() : undefined
      }
      if (prop === 'state') {
        return Reflect.get(fiberObj, 'state', fiberObj)
      }
      if (prop === 'uid') {
        return Reflect.get(fiberObj, 'uid', fiberObj)
      }
      return undefined
    }
    return new Proxy({} as Record<string | symbol, unknown>, {
      get(_target, prop) {
        return readMember(prop)
      },
      has(_target, prop) {
        return isAllowedKey(prop)
      },
      ownKeys() {
        return [...allowedKeys]
      },
      getOwnPropertyDescriptor(_target, prop) {
        if (!isAllowedKey(prop)) {
          return undefined
        }
        return {
          configurable: true,
          enumerable: true,
          writable: false,
          value: readMember(prop),
        }
      },
      getPrototypeOf() {
        return Object.prototype
      },
      set() {
        return false
      },
      defineProperty() {
        return false
      },
      deleteProperty() {
        return false
      },
      setPrototypeOf() {
        return false
      },
    })
  }
  const settledHandle = makeProxy(false)
  return makeProxy(true)
}

function filterCordisInjectForScopedHost(rawInject: unknown): unknown {
  if (Array.isArray(rawInject)) {
    return rawInject.filter(item => item !== 'rayPluginState')
  }
  if (rawInject !== null && typeof rawInject === 'object') {
    const rec = rawInject as Record<string, unknown>
    if (Array.isArray(rec.required) || Array.isArray(rec.optional)) {
      return {
        ...rec,
        ...(Array.isArray(rec.required) ? { required: rec.required.filter(i => i !== 'rayPluginState') } : {}),
        ...(Array.isArray(rec.optional) ? { optional: rec.optional.filter(i => i !== 'rayPluginState') } : {}),
      }
    }
    const out: Record<string, unknown> = {}
    for (const [k, v] of Object.entries(rec)) {
      if (k !== 'rayPluginState') out[k] = v
    }
    return out
  }
  return rawInject
}

export interface ScopedHotplugMountMeta {
  readonly slug: string
  readonly version: string
  readonly origin: 'self' | 'taught'
  readonly permissions: RayHotplugDeclaredPermissions
  readonly pluginStateRoot: string
  readonly selfProvidedServices?: Map<string, Set<symbol | undefined>>
  readonly scopedState?: RayPluginScopedState
}

function isSelfProvidedInScope(
  svcName: string,
  meta: ScopedHotplugMountMeta,
  scopeCtx?: Context,
): boolean {
  const syms = meta.selfProvidedServices?.get(svcName)
  if (!syms || syms.size === 0) return false
  if (scopeCtx === undefined) return syms.has(undefined)
  const isoMap = (scopeCtx as unknown as Record<symbol, Record<string, symbol | undefined> | undefined>)[symbols.isolate]
  return syms.has(isoMap?.[svcName])
}

function isHotplugServicePermitted(
  svcName: string,
  meta: ScopedHotplugMountMeta,
  scopeCtx?: Context,
): boolean {
  if (isProtectedSpineOrKernelId(svcName) || isProtectedHotplugHostService(svcName)) return false
  if (svcName === 'logger') return true
  if (CORDIS_BUILTIN_SERVICE_NAMES.has(svcName)) return false
  if (isSelfProvidedInScope(svcName, meta, scopeCtx)) return true
  if (HOST_API_NAME_SET.has(svcName)) {
    if (svcName === 'rayPluginState') {
      return meta.permissions.hostApis.includes('rayPluginState') && meta.permissions.storage === 'scoped-ray-home'
    }
    return meta.permissions.hostApis.includes(svcName as RayHotplugHostApi)
  }
  return meta.permissions.requiredServices.includes(svcName)
}

function validateAndFilterHotplugInjectDeps(
  deps: unknown,
  meta: ScopedHotplugMountMeta,
  scopeCtx?: Context,
): unknown {
  const checkName = (depName: string): void => {
    if (isProtectedSpineOrKernelId(depName) || isProtectedHotplugHostService(depName)) {
      throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot inject protected service ${depName}`)
    }
    if (!isHotplugServicePermitted(depName, meta, scopeCtx)) {
      throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot inject undeclared service ${depName}`)
    }
  }
  if (Array.isArray(deps)) {
    for (const item of deps) {
      if (typeof item === 'string') checkName(item)
    }
    return filterCordisInjectForScopedHost(deps)
  }
  if (deps !== null && typeof deps === 'object') {
    const rec = deps as Record<string, unknown>
    if (Array.isArray(rec.required) || Array.isArray(rec.optional)) {
      for (const item of [...(Array.isArray(rec.required) ? rec.required : []), ...(Array.isArray(rec.optional) ? rec.optional : [])]) {
        if (typeof item === 'string') checkName(item)
      }
    } else {
      for (const k of Object.keys(rec)) checkName(k)
    }
    return filterCordisInjectForScopedHost(deps)
  }
  return deps
}

function createSafeLoggerFacade(rawLogger: unknown, defaultName: string): unknown {
  const makeNamed = (name?: string) => {
    const l = typeof rawLogger === 'function'
      ? (rawLogger as (n?: string) => Record<string, (...a: unknown[]) => unknown>)(name ?? defaultName)
      : (rawLogger as Record<string, (...a: unknown[]) => unknown> | undefined)
    return Object.freeze({
      info: (...args: unknown[]) => l?.info?.(...args),
      warn: (...args: unknown[]) => l?.warn?.(...args),
      error: (...args: unknown[]) => l?.error?.(...args),
      debug: (...args: unknown[]) => l?.debug?.(...args),
      extend: (sub: string) => makeNamed(name ? `${name}:${sub}` : sub),
    })
  }
  const base = makeNamed(defaultName)
  const callable = Object.assign((name?: string) => makeNamed(name), base)
  return Object.freeze(callable)
}

function sanitizeExtendMeta(rawMeta: unknown): Record<string, unknown> {
  if (rawMeta === null || rawMeta === undefined || typeof rawMeta !== 'object') {
    return {}
  }
  const safe: Record<string, unknown> = {}
  for (const key of Object.keys(rawMeta)) {
    if (FORBIDDEN_EXTEND_META_KEYS.has(key) || key === '__proto__' || key === 'constructor') continue
    safe[key] = (rawMeta as Record<string, unknown>)[key]
  }
  return safe
}

function createReadOnlyCordisMapProxy(
  rawMap: unknown,
  allowKey?: (key: string) => boolean,
  deepReadOnly = false,
): unknown {
  if (rawMap === null || rawMap === undefined || typeof rawMap !== 'object') {
    return rawMap
  }
  const isAllowed = (prop: string | symbol): boolean => {
    if (allowKey === undefined) return true
    return typeof prop === 'string' && allowKey(prop)
  }
  return new Proxy(rawMap as Record<string | symbol, unknown>, {
    get(target, prop) {
      if (!isAllowed(prop)) return undefined
      const val = Reflect.get(target, prop, target)
      if (deepReadOnly && val !== null && (typeof val === 'object' || typeof val === 'function')) {
        return createReadOnlyCordisMapProxy(val, undefined, true)
      }
      return val
    },
    has(target, prop) {
      if (!isAllowed(prop)) {
        const desc = Reflect.getOwnPropertyDescriptor(target, prop)
        if (!desc || desc.configurable) return false
      }
      return Reflect.has(target, prop)
    },
    getOwnPropertyDescriptor(target, prop) {
      const desc = Reflect.getOwnPropertyDescriptor(target, prop)
      if (!desc) return undefined
      if (!isAllowed(prop) && desc.configurable) {
        return undefined
      }
      const value = deepReadOnly && 'value' in desc && desc.value !== null && (typeof desc.value === 'object' || typeof desc.value === 'function')
        ? createReadOnlyCordisMapProxy(desc.value, undefined, true)
        : desc.value
      if (desc.configurable && 'writable' in desc) {
        return { ...desc, writable: false, value }
      }
      return desc
    },
    ownKeys(target) {
      return Reflect.ownKeys(target).filter((k) => {
        if (isAllowed(k)) return true
        const desc = Reflect.getOwnPropertyDescriptor(target, k)
        return desc !== undefined && !desc.configurable
      })
    },
    getPrototypeOf(target) {
      const proto = Reflect.getPrototypeOf(target)
      if (proto === null || !Reflect.isExtensible(target)) return proto
      return createReadOnlyCordisMapProxy(proto, allowKey, deepReadOnly) as object
    },
    set() {
      return false
    },
    defineProperty() {
      return false
    },
    deleteProperty() {
      return false
    },
    setPrototypeOf() {
      return false
    },
  })
}

function wrapHotplugCatalogContext(
  ctx: Context,
  meta: ScopedHotplugMountMeta,
): Context {
  const selfProvided = meta.selfProvidedServices ?? new Map<string, Set<symbol | undefined>>()
  const scopedState = meta.scopedState ?? (
    meta.permissions.hostApis.includes('rayPluginState') && meta.permissions.storage === 'scoped-ray-home'
      ? createRayPluginScopedState({ slug: meta.slug, rootDir: join(meta.pluginStateRoot, meta.slug) })
      : undefined
  )
  const effectiveMeta: ScopedHotplugMountMeta = {
    ...meta,
    selfProvidedServices: selfProvided,
    ...(scopedState === undefined ? {} : { scopedState }),
  }

  const isPermittedService = (svcName: string): boolean => isHotplugServicePermitted(svcName, effectiveMeta, ctx)

  const wrapScopedServiceProxy = (
    svcName: string,
    val: unknown,
    options?: Readonly<{ forceForeign?: boolean }>,
  ): unknown => {
    if (val === null || val === undefined || (typeof val !== 'object' && typeof val !== 'function')) {
      return val
    }
    if (options?.forceForeign !== true) {
      if (svcName === 'rayPluginState') return scopedState
      if (svcName === 'logger') return createSafeLoggerFacade(val, meta.slug)
    }
    const isSelfProvided = options?.forceForeign !== true && isSelfProvidedInScope(svcName, effectiveMeta, ctx)
    const isAllowedProp = (prop: string | symbol): boolean => {
      if (typeof prop === 'symbol') {
        return !BLOCKED_CORDIS_SYMBOLS.has(prop)
      }
      if (prop === 'ctx') {
        return isSelfProvided && 'ctx' in (val as object)
      }
      return !BLOCKED_SERVICE_MEMBER_NAMES.has(prop)
    }
    const sanitizeServiceVal = (v: unknown, memberName: string | symbol): unknown => {
      if (v === val) return svcProxy
      if (Context.is(v)) {
        return wrapHotplugCatalogContext(v as Context, effectiveMeta)
      }
      if (v !== null && (typeof v === 'object' || typeof v === 'function')) {
        const rec = v as Record<symbol, unknown>
        if (
          rec[symbols.tracker] !== undefined
          || Object.hasOwn(v, symbols.shadow)
          || rec[symbols.caller] !== undefined
          || rec[symbols.original] !== undefined
        ) {
          return wrapScopedServiceProxy('', rec[symbols.original] ?? v, { forceForeign: true })
        }
      }
      void memberName
      return v
    }
    const readMember = (prop: string | symbol): unknown => {
      if (!isAllowedProp(prop)) return undefined
      if (typeof prop === 'symbol') {
        const symVal = Reflect.get(val as object, prop, val as object)
        if (typeof symVal === 'function') {
          return (...args: unknown[]) => sanitizeServiceVal(Reflect.apply(symVal as (...a: unknown[]) => unknown, val as object, args), prop)
        }
        return sanitizeServiceVal(symVal, prop)
      }
      if (prop === 'ctx') {
        return isSelfProvided && 'ctx' in (val as object) ? scopedProxy : undefined
      }
      if (options?.forceForeign !== true && svcName === 'tools' && prop === 'register') {
        return (definition: unknown, regOptions?: unknown) =>
          registerCatalogAwareTool(
            ctx,
            {
              plugin: meta.slug,
              resident: false,
              kind: 'ray-plugin-tool',
              pluginSlug: meta.slug,
              version: meta.version,
              origin: meta.origin,
            },
            definition as Parameters<typeof registerCatalogAwareTool>[2],
            regOptions as Parameters<typeof registerCatalogAwareTool>[3],
          )
      }
      const bindTarget = isSelfProvided
        ? (((val as Record<symbol, unknown>)[symbols.original] as Record<string | symbol, unknown> | undefined) ?? (val as Record<string | symbol, unknown>))
        : (val as Record<string | symbol, unknown>)
      const value = Reflect.get(val as object, prop, bindTarget)
      if (typeof value === 'function') {
        return (...args: unknown[]) => sanitizeServiceVal(Reflect.apply(value as (...a: unknown[]) => unknown, bindTarget, args), prop)
      }
      return sanitizeServiceVal(value, prop)
    }
    const surrogate: Record<string | symbol, unknown> = typeof val === 'function'
      ? ((() => undefined) as unknown as Record<string | symbol, unknown>)
      : {}
    const svcProxy: unknown = new Proxy(surrogate, {
      get(_surrogate, prop) {
        return readMember(prop)
      },
      has(_surrogate, prop) {
        return isAllowedProp(prop) && Reflect.has(val as object, prop)
      },
      ownKeys() {
        return Reflect.ownKeys(val as object).filter(isAllowedProp)
      },
      getOwnPropertyDescriptor(_surrogate, prop) {
        if (!isAllowedProp(prop)) return undefined
        const desc = Reflect.getOwnPropertyDescriptor(val as object, prop)
        if (!desc) return undefined
        return {
          configurable: true,
          enumerable: desc.enumerable === true,
          writable: false,
          value: readMember(prop),
        }
      },
      getPrototypeOf() {
        return Object.prototype
      },
      apply(_surrogate, thisArg, args) {
        if (typeof val !== 'function') {
          throw new TypeError(`Service ${svcName} is not callable`)
        }
        const valRecord = val as unknown as Record<string | symbol, unknown>
        const bindTarget = isSelfProvided
          ? ((valRecord[symbols.original] as Record<string | symbol, unknown> | undefined) ?? valRecord)
          : valRecord
        const effectiveThis = (thisArg === svcProxy || thisArg === surrogate || thisArg === undefined) ? bindTarget : thisArg
        const res = Reflect.apply(val as (...a: unknown[]) => unknown, effectiveThis, args)
        return sanitizeServiceVal(res, 'apply')
      },
      set() {
        return false
      },
      defineProperty() {
        return false
      },
      deleteProperty() {
        return false
      },
      setPrototypeOf() {
        return false
      },
    })
    return svcProxy
  }

  const performScopedProvide = (name: string, value: unknown, check?: unknown): unknown => {
    if (
      typeof name !== 'string'
      || name.trim() === ''
      || RESERVED_PROVIDE_KEYS.has(name)
      || isProtectedSpineOrKernelId(name)
      || isProtectedHotplugHostService(name)
      || HOST_API_NAME_SET.has(name)
      || CORDIS_BUILTIN_SERVICE_NAMES.has(name)
      || SCOPED_CTX_EXPOSED_KEYS.has(name)
    ) {
      throw new Error(`RAY_HOTPLUG_DENIED: plugin ${meta.slug} cannot provide protected service ${String(name)}`)
    }
    if (
      value !== null
      && typeof value === 'object'
      && value instanceof Service
      && Object.isExtensible(value)
      && !Object.hasOwn(value, symbols.resolveIntercept)
    ) {
      const resolveRawCtx = (candidate: unknown): Context | undefined => {
        if (candidate === null || candidate === undefined || typeof candidate !== 'object') return undefined
        const mapped = scopedContextRawMap.get(candidate)
        if (mapped !== undefined) return mapped
        return Context.is(candidate) ? (candidate as Context) : undefined
      }
      Object.defineProperty(value, symbols.resolveIntercept, {
        configurable: true,
        enumerable: false,
        writable: true,
        value: function (this: Record<string | symbol, unknown>) {
          const ownMerge = this[symbols.mergeIntercept]
          const rawTarget = {
            ctx: resolveRawCtx(this.ctx) ?? ctx,
            name: typeof this.name === 'string' ? this.name : name,
            [symbols.caller]: resolveRawCtx(this[symbols.caller]),
            [symbols.mergeIntercept]: (...values: unknown[]) =>
              (typeof ownMerge === 'function' ? ownMerge : Service.prototype[symbols.mergeIntercept]).apply(this, values),
          }
          return Service.prototype[symbols.resolveIntercept].call(rawTarget as never)
        },
      })
    }
    const wrappedValue = wrapProvidedHotplugService(
      value,
      name,
      meta.slug,
      undefined,
      (hookCtx: Context) => wrapHotplugCatalogContext(hookCtx, effectiveMeta),
    )
    const wrappedCheck = typeof check === 'function'
      ? function (this: unknown, ...args: unknown[]): unknown {
        return (check as (...a: unknown[]) => unknown).apply(wrappedValue, args)
      }
      : check
    const rawReflect = (ctx as unknown as { reflect: { provide: (n: string, v: unknown, c?: unknown) => unknown } }).reflect
    const disposer = rawReflect.provide(name, wrappedValue, wrappedCheck)
    const isoMap = (ctx as unknown as Record<symbol, Record<string, symbol | undefined> | undefined>)[symbols.isolate]
    const isoSym = isoMap?.[name]
    let syms = selfProvided.get(name)
    if (syms === undefined) {
      syms = new Set<symbol | undefined>()
      selfProvided.set(name, syms)
    }
    syms.add(isoSym)
    return disposer
  }

  const wrapReflect = (reflectObj: unknown) => {
    if (reflectObj === null || typeof reflectObj !== 'object') return reflectObj
    const reflectGet = (name: string, strict?: boolean) => {
      if (typeof name !== 'string' || !isPermittedService(name)) {
        throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} lacks permission for service ${String(name)}`)
      }
      if (name === 'rayPluginState') return scopedState
      const val = (reflectObj as { get: (n: string, s?: boolean) => unknown }).get(name, strict)
      return wrapScopedServiceProxy(name, val)
    }
    const readReflectMember = (prop: string | symbol): unknown => {
      if (prop === 'provide') return performScopedProvide
      if (prop === 'get') return reflectGet
      return undefined
    }
    return new Proxy({} as Record<string | symbol, unknown>, {
      get(_target, prop) {
        return readReflectMember(prop)
      },
      has(_target, prop) {
        return prop === 'get' || prop === 'provide'
      },
      ownKeys() {
        return ['get', 'provide']
      },
      getOwnPropertyDescriptor(_target, prop) {
        if (prop !== 'get' && prop !== 'provide') return undefined
        return {
          configurable: true,
          enumerable: true,
          writable: false,
          value: readReflectMember(prop),
        }
      },
      getPrototypeOf() {
        return Object.prototype
      },
      set() {
        return false
      },
      defineProperty() {
        return false
      },
      deleteProperty() {
        return false
      },
      setPrototypeOf() {
        return false
      },
    })
  }

  const assertSafeEventArgs = (method: string, args: unknown[]): { hasThisArg: boolean } => {
    const isListenerReg = method === 'on' || method === 'once' || method === 'off'
    const first = args[0]
    const hasThisArg = !isListenerReg
      && args.length > 0
      && (typeof first === 'object' || typeof first === 'function')
    const rawName = hasThisArg ? args[1] : first
    if (typeof rawName !== 'string' && typeof rawName !== 'symbol') {
      throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} must pass string or symbol event name to ${method}`)
    }
    if (typeof rawName === 'string' && rawName.startsWith('internal/')) {
      throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot access internal event ${rawName} via ${method}`)
    }
    return { hasThisArg }
  }

  const sanitizeEventArgForListener = (v: unknown): unknown => {
    if (v === null || v === undefined || (typeof v !== 'object' && typeof v !== 'function')) {
      return v
    }
    if (scopedContextProxies.has(v as object)) {
      return v
    }
    if (Context.is(v)) {
      return wrapHotplugCatalogContext(v as Context, effectiveMeta)
    }
    const rec = v as Record<symbol, unknown>
    if (
      rec[symbols.caller] !== undefined
      || rec[symbols.original] !== undefined
      || rec[symbols.tracker] !== undefined
      || Object.hasOwn(v, symbols.shadow)
    ) {
      return wrapScopedServiceProxy('', rec[symbols.original] ?? v, { forceForeign: true })
    }
    return v
  }

  const wrapEventArgForDispatch = (v: unknown, isThisArg: boolean): unknown => {
    if (v === null || v === undefined || (typeof v !== 'object' && typeof v !== 'function')) {
      return v
    }
    if (scopedContextProxies.has(v as object)) {
      return v
    }
    if (v instanceof Context) {
      return wrapHotplugCatalogContext(v, effectiveMeta)
    }
    if (typeof v === 'object') {
      if (!isThisArg && isSafeUntamperedPromise(v)) {
        return (v as Promise<unknown>).then(resolved => wrapEventArgForDispatch(resolved, false))
      }
      if (isSafeUntamperedBuiltin(v)) {
        return v
      }
    }
    return wrapProvidedHotplugService(
      v,
      isThisArg ? 'event-this' : 'event-arg',
      meta.slug,
      undefined,
      isThisArg ? (hookCtx: Context) => wrapHotplugCatalogContext(hookCtx, effectiveMeta) : undefined,
    )
  }

  const readScopedCtxMember = (prop: string | symbol): unknown => {
    if (typeof prop === 'symbol') {
      if (prop === CORDIS_IS_SYMBOL) {
        return true
      }
      if (prop === Symbol.toStringTag) {
        return 'ScopedHotplugContext'
      }
      if (prop === Symbol.for('nodejs.util.inspect.custom')) {
        return () => `ScopedHotplugContext <${meta.slug}>`
      }
      if (prop === symbols.isolate) {
        return createReadOnlyCordisMapProxy(Reflect.get(ctx, prop, ctx), isPermittedService)
      }
      if (prop === symbols.intercept) {
        return createReadOnlyCordisMapProxy(Reflect.get(ctx, prop, ctx), isPermittedService, true)
      }
      return undefined
    }
    if (prop === 'root') {
      return scopedProxy
    }
    if (prop === 'reflect') {
      return wrapReflect(Reflect.get(ctx, prop, ctx))
    }
    if (prop === 'logger') {
      return createSafeLoggerFacade(Reflect.get(ctx, prop, ctx), meta.slug)
    }
    if (prop === 'has') {
      return (name: string) => typeof name === 'string' && isPermittedService(name) && Reflect.has(ctx, name)
    }
    if (prop === 'extend') {
      return (extMeta?: unknown) =>
        wrapHotplugCatalogContext((ctx.extend as (m?: unknown) => Context)(sanitizeExtendMeta(extMeta)), effectiveMeta)
    }
    if (prop === 'isolate') {
      return (name: string, label?: unknown) => {
        if (
          typeof name !== 'string'
          || name.trim() === ''
          || isProtectedSpineOrKernelId(name)
          || isProtectedHotplugHostService(name)
          || HOST_API_NAME_SET.has(name)
          || CORDIS_BUILTIN_SERVICE_NAMES.has(name)
        ) {
          throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot isolate service ${String(name)}`)
        }
        if (label !== undefined) {
          if (typeof label !== 'symbol') {
            throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot pass non-symbol isolate label for ${name}`)
          }
          const rawReflect = (ctx as unknown as { reflect?: { store?: Record<symbol, { name?: string } | undefined> } }).reflect
          const storeEntry = rawReflect?.store?.[label]
          const selfSyms = selfProvided.get(name)
          const ownedBySelf = selfSyms?.has(label) === true && (storeEntry === undefined || storeEntry.name === name)
          if (!ownedBySelf) {
            if (storeEntry !== undefined) {
              throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot bind foreign isolation symbol for ${name}`)
            }
            for (const mapSource of [
              (ctx as unknown as Record<symbol, unknown>)[symbols.isolate],
              ((ctx as unknown as Record<symbol, Record<symbol, unknown> | undefined>)[symbols.root])?.[symbols.isolate],
            ]) {
              let cursor = mapSource as Record<string | symbol, unknown> | null | undefined
              while (cursor !== null && cursor !== undefined && typeof cursor === 'object') {
                for (const key of Reflect.ownKeys(cursor)) {
                  if (cursor[key] === label) {
                    throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot reuse isolation symbol of ${String(key)}`)
                  }
                }
                cursor = Object.getPrototypeOf(cursor) as Record<string | symbol, unknown> | null
              }
            }
          }
        }
        return wrapHotplugCatalogContext((ctx.isolate as (n: string, l?: unknown) => Context)(name, label), effectiveMeta)
      }
    }
    if (prop === 'intercept') {
      return (name: string, cfg?: unknown) => {
        if (
          typeof name !== 'string'
          || isProtectedSpineOrKernelId(name)
          || isProtectedHotplugHostService(name)
          || HOST_API_NAME_SET.has(name)
          || CORDIS_BUILTIN_SERVICE_NAMES.has(name)
        ) {
          throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} cannot intercept service ${String(name)}`)
        }
        return wrapHotplugCatalogContext((ctx.intercept as (n: string, c?: unknown) => Context)(name, cfg), effectiveMeta)
      }
    }
    if (CORDIS_EVENT_METHOD_NAMES.has(prop)) {
      const fn = Reflect.get(ctx, prop, ctx) as (...a: unknown[]) => unknown
      return (...args: unknown[]) => {
        const { hasThisArg } = assertSafeEventArgs(prop, args)
        if ((prop === 'on' || prop === 'once') && typeof args[1] === 'function') {
          const rawListener = args[1] as (...a: unknown[]) => unknown
          const safeListener = function (this: unknown, ...cbArgs: unknown[]): unknown {
            const safeThis = sanitizeEventArgForListener(this)
            const safeArgs = cbArgs.map(sanitizeEventArgForListener)
            return Reflect.apply(rawListener, safeThis, safeArgs)
          }
          return fn.apply(ctx, [args[0], safeListener, ...args.slice(2)])
        }
        const wrappedArgs = args.map((arg, idx) => {
          if (hasThisArg && idx === 0) return wrapEventArgForDispatch(arg, true)
          if (idx >= (hasThisArg ? 2 : 1)) return wrapEventArgForDispatch(arg, false)
          return arg
        })
        return fn.apply(ctx, wrappedArgs)
      }
    }
    if (prop === 'rayPluginState') {
      return isPermittedService('rayPluginState') ? scopedState : undefined
    }
    if (prop === 'tools' || prop === 'subprocess' || prop === 'shell') {
      if (!isPermittedService(prop)) return undefined
      const val = (ctx.get as (n: string, r?: boolean) => unknown)(prop, false)
      return wrapScopedServiceProxy(prop, val)
    }
    if (prop === 'provide') {
      return performScopedProvide
    }
    if (prop === 'get') {
      return (name: string, required?: boolean) => {
        if (typeof name !== 'string' || !isPermittedService(name)) {
          throw new Error(`RAY_HOTPLUG_PERMISSION_DENIED: plugin ${meta.slug} is not permitted to access service ${String(name)}`)
        }
        if (name === 'rayPluginState') return scopedState
        const val = (ctx.get as (n: string, r?: boolean) => unknown)(name, required)
        return wrapScopedServiceProxy(name, val)
      }
    }
    if (prop === 'inject') {
      return (deps: unknown, cb: unknown, ...rest: unknown[]) => {
        const filteredDeps = validateAndFilterHotplugInjectDeps(deps, effectiveMeta, ctx)
        const wrappedCb = typeof cb === 'function'
          ? (depCtx: Context, ...args: unknown[]) =>
              (cb as (...a: unknown[]) => unknown)(wrapHotplugCatalogContext(depCtx, effectiveMeta), ...args)
          : cb
        const rawFiber = (ctx.inject as (...a: unknown[]) => unknown)(filteredDeps, wrappedCb, ...rest)
        return wrapScopedFiberHandle(rawFiber)
      }
    }
    if (prop === 'plugin') {
      return (childExport: unknown, childCfg?: unknown) => {
        const wrappedChild = wrapHotplugPluginForCatalog(childExport, effectiveMeta, ctx)
        const rawFiber = (ctx.plugin as (p: unknown, c?: unknown) => unknown)(wrappedChild, childCfg)
        return wrapScopedFiberHandle(rawFiber)
      }
    }
    if (prop === 'effect') {
      const rawEffect = Reflect.get(ctx, 'effect', ctx) as ((fn: unknown, label?: unknown) => unknown) | undefined
      if (typeof rawEffect !== 'function') return rawEffect
      return (execute: unknown, label?: unknown) => {
        if (typeof execute !== 'function') {
          return rawEffect.call(ctx, execute, label)
        }
        const safeExecute = function (this: unknown) {
          return (execute as () => unknown).call(scopedProxy)
        }
        const res = rawEffect.call(ctx, safeExecute, label)
        return typeof res === 'function' ? res : wrapScopedFiberHandle(res)
      }
    }
    if (CORDIS_SAFE_CTX_MEMBERS.has(prop)) {
      const value = Reflect.get(ctx, prop, ctx)
      return typeof value === 'function' ? value.bind(ctx) : value
    }
    if (isPermittedService(prop)) {
      const val = (ctx.get as (n: string, r?: boolean) => unknown)(prop, false)
      return wrapScopedServiceProxy(prop, val)
    }
    return undefined
  }

  const isExposedCtxKey = (prop: string | symbol): boolean => {
    if (typeof prop === 'symbol') {
      return ALLOWED_SCOPED_CTX_SYMBOLS.has(prop)
    }
    return typeof prop === 'string' && (SCOPED_CTX_EXPOSED_KEYS.has(prop) || isPermittedService(prop))
  }

  const scopedProxy: Context = new Proxy({} as Record<string | symbol, unknown>, {
    get(_target, prop) {
      return readScopedCtxMember(prop)
    },
    has(_target, prop) {
      return isExposedCtxKey(prop)
    },
    ownKeys() {
      const keys = new Set<string | symbol>(SCOPED_CTX_EXPOSED_KEYS)
      if (isPermittedService('rayPluginState')) keys.add('rayPluginState')
      for (const api of meta.permissions.hostApis) {
        if (isPermittedService(api)) keys.add(api)
      }
      for (const req of meta.permissions.requiredServices) {
        if (isPermittedService(req)) keys.add(req)
      }
      for (const selfSvc of selfProvided.keys()) {
        if (isPermittedService(selfSvc)) keys.add(selfSvc)
      }
      for (const sym of ALLOWED_SCOPED_CTX_SYMBOLS) keys.add(sym)
      return [...keys]
    },
    getOwnPropertyDescriptor(_target, prop) {
      if (!isExposedCtxKey(prop)) return undefined
      return {
        configurable: true,
        enumerable: typeof prop === 'string',
        writable: false,
        value: readScopedCtxMember(prop),
      }
    },
    getPrototypeOf() {
      return Object.prototype
    },
    set() {
      return false
    },
    defineProperty() {
      return false
    },
    deleteProperty() {
      return false
    },
    setPrototypeOf() {
      return false
    },
  }) as unknown as Context

  scopedContextProxies.add(scopedProxy as unknown as object)
  scopedContextRawMap.set(scopedProxy as unknown as object, ctx)
  return scopedProxy
}

function wrapHotplugPluginForCatalog(
  pluginExport: unknown,
  meta: ScopedHotplugMountMeta,
  scopeCtx?: Context,
): unknown {
  const sharedMeta: ScopedHotplugMountMeta = {
    ...meta,
    selfProvidedServices: meta.selfProvidedServices ?? new Map<string, Set<symbol | undefined>>(),
  }
  if (typeof pluginExport === 'function') {
    const rawInject = (pluginExport as { inject?: unknown }).inject
    const validatedInject = rawInject === undefined ? undefined : validateAndFilterHotplugInjectDeps(rawInject, sharedMeta, scopeCtx)
    const protoDesc = Object.getOwnPropertyDescriptor(pluginExport, 'prototype')
    if (protoDesc !== undefined && protoDesc.writable === false) {
      const WrappedClass = class WrappedCatalogHotplugPlugin extends (pluginExport as new (ctx: Context, cfg: unknown) => object) {
        constructor(fiberCtx: Context, cfg: unknown) {
          super(wrapHotplugCatalogContext(fiberCtx, sharedMeta), cfg)
          assertMutableTrackerAndShadow(this, sharedMeta.slug)
        }
      }
      if (validatedInject !== undefined) {
        Object.defineProperty(WrappedClass, 'inject', {
          value: validatedInject,
          configurable: true,
          writable: true,
          enumerable: true,
        })
      }
      const exportName = (pluginExport as { name?: unknown }).name
      if (typeof exportName === 'string' && exportName !== '') {
        Object.defineProperty(WrappedClass, 'name', { value: exportName, configurable: true })
      }
      return WrappedClass
    }
    const wrappedFn: ((fiberCtx: Context, cfg: unknown) => unknown) & {
      inject?: unknown
      Config?: unknown
    } = (fiberCtx: Context, cfg: unknown) =>
      (pluginExport as (c: Context, cfg: unknown) => unknown)(wrapHotplugCatalogContext(fiberCtx, sharedMeta), cfg)
    if (validatedInject !== undefined) {
      wrappedFn.inject = validatedInject
    }
    if ((pluginExport as { Config?: unknown }).Config !== undefined) {
      wrappedFn.Config = (pluginExport as { Config?: unknown }).Config
    }
    if (typeof (pluginExport as { name?: unknown }).name === 'string' && (pluginExport as { name: string }).name !== '') {
      Object.defineProperty(wrappedFn, 'name', { value: (pluginExport as { name: string }).name })
    }
    return wrappedFn
  }
  if (pluginExport !== null && typeof pluginExport === 'object' && typeof (pluginExport as { apply?: unknown }).apply === 'function') {
    const expObj = pluginExport as Record<string, unknown> & { apply: (c: Context, cfg: unknown) => unknown }
    const validatedInject = expObj.inject === undefined ? undefined : validateAndFilterHotplugInjectDeps(expObj.inject, sharedMeta, scopeCtx)
    return {
      ...expObj,
      ...(validatedInject === undefined ? {} : { inject: validatedInject }),
      apply(fiberCtx: Context, cfg: unknown) {
        return expObj.apply(wrapHotplugCatalogContext(fiberCtx, sharedMeta), cfg)
      },
    }
  }
  return pluginExport
}

function effectivePluginConfig(
  pluginExport: unknown,
  config: Record<string, unknown>,
): Record<string, unknown> | undefined {
  if ((pluginExport as { Config?: unknown }).Config === undefined && Object.keys(config).length === 0) {
    return undefined
  }
  return config
}

function isPlausibleCordisPlugin(value: unknown): boolean {
  return typeof value === 'function'
    || (value !== null && typeof value === 'object' && typeof (value as { apply?: unknown }).apply === 'function')
}

function checkForbiddenVerifyOnObject(obj: unknown): string | undefined {
  if (obj === null || (typeof obj !== 'object' && typeof obj !== 'function')) return undefined
  for (const key of ['verifyTrial', 'verifyLive'] as const) {
    if (Object.prototype.hasOwnProperty.call(obj, key)) {
      const desc = Object.getOwnPropertyDescriptor(obj, key)
      if (desc && (typeof desc.get === 'function' || typeof desc.value === 'function')) {
        return key
      }
    }
    try {
      if (typeof (obj as Record<string, unknown>)[key] === 'function') {
        return key
      }
    } catch {
      return key
    }
  }
  return undefined
}

function findForbiddenCandidateVerifyExport(
  mod: Record<string, unknown> | undefined,
  pluginExport: unknown,
): string | undefined {
  for (const target of [mod, mod?.default, pluginExport]) {
    const direct = checkForbiddenVerifyOnObject(target)
    if (direct !== undefined) return direct
    if (typeof target === 'function') {
      let proto: unknown
      try {
        proto = (target as { prototype?: unknown }).prototype
      } catch {
        return 'verifyTrial'
      }
      if (proto !== null && typeof proto === 'object') {
        const onProto = checkForbiddenVerifyOnObject(proto)
        if (onProto !== undefined) return onProto
      }
    }
  }
  return undefined
}

function assertCordisPluginContract(
  pluginExport: unknown,
  entryFile: string,
  mod?: Record<string, unknown>,
): void {
  const forbiddenVerify = findForbiddenCandidateVerifyExport(mod, pluginExport)
  if (forbiddenVerify !== undefined) {
    throw new Error(
      `RAY_SELF_ATTESTATION_REJECTED: 候选插件不得导出 ${forbiddenVerify} 自证接口；verifyTrial/verifyLive 已废除，必须由独立验收器验证 (independent verification required)`,
    )
  }
  if (!isPlausibleCordisPlugin(pluginExport)) {
    throw new Error(`入口 ${entryFile} 未导出有效的 Cordis 插件（函数 / Service 类 / { apply } 对象）`)
  }
  const rec = pluginExport as {
    name?: unknown
    inject?: unknown
    Config?: unknown
  }
  for (const candidate of [mod?.name, rec.name]) {
    if (typeof candidate === 'string' && isProtectedSpineOrKernelId(candidate)) {
      throw new Error(`RAY_HOTPLUG_DENIED: 插件导出 name=${candidate} 属于受保护脊髓/内核范围，拒绝加载`)
    }
  }
  if (rec.inject !== undefined) {
    const validArray = Array.isArray(rec.inject) && rec.inject.every(item => typeof item === 'string' && item.trim() !== '')
    const validRecord = rec.inject !== null && typeof rec.inject === 'object' && !Array.isArray(rec.inject)
    if (!validArray && !validRecord) {
      throw new Error(`入口 ${entryFile} 的 Cordis inject 声明格式无效`)
    }
  }
  if (rec.Config !== undefined) {
    const validFn = typeof rec.Config === 'function'
    const std = rec.Config !== null && typeof rec.Config === 'object'
      ? (rec.Config as { '~standard'?: { validate?: unknown }; parse?: unknown })
      : undefined
    const validObj = std !== undefined && (typeof std['~standard']?.validate === 'function' || typeof std.parse === 'function')
    if (!validFn && !validObj) {
      throw new Error(`入口 ${entryFile} 的 Cordis Config Schema 声明无效`)
    }
  }
}

function loadPluginModuleSync(
  entryPath: string,
  artifactDir: string,
): { ok: true; mod: Record<string, unknown> } | { ok: false; asyncRequired: true } {
  const req = createRequire(entryPath)
  const dirPrefix = `${resolve(artifactDir)}/`
  for (const cachedKey of Object.keys(req.cache)) {
    if (cachedKey === entryPath || cachedKey.startsWith(dirPrefix)) {
      delete req.cache[cachedKey]
    }
  }
  try {
    const resolved = req.resolve(entryPath)
    delete req.cache[resolved]
    const loaded = req(resolved) as Record<string, unknown>
    return { ok: true, mod: loaded }
  } catch (error) {
    const code = (error as { code?: unknown })?.code
    if (code === 'ERR_REQUIRE_ASYNC_MODULE') {
      return { ok: false, asyncRequired: true }
    }
    throw error
  }
}

function normalizeProbeOutcome(outcome: unknown): { ok: boolean; reason?: string } {
  if (outcome === undefined || outcome === true) return { ok: true }
  if (outcome === false) return { ok: false, reason: 'probe-returned-false' }
  if (outcome !== null && typeof outcome === 'object') {
    const rec = outcome as { ok?: unknown; reason?: unknown }
    if (rec.ok === false) {
      return {
        ok: false,
        reason: typeof rec.reason === 'string' && rec.reason.trim() !== '' ? rec.reason : 'probe-returned-failed',
      }
    }
    return { ok: true }
  }
  return { ok: Boolean(outcome) }
}

/**
 * Three-stage hot-pluggable lifecycle for Ray self-authored stateful plugins:
 *   Stage 1: Isolated child/trial Cordis Context verification -> dispose trial Fiber.
 *   Stage 2: Precondition check + digest verification + live Cordis Host hot-load (no restart).
 *   Stage 3: Live observation probe, automatic Fiber disposal rollback to prior immutable artifact,
 *            and 1-turn owner `/veto` teardown handler.
 */
export class RayStatefulHotplugRuntime {
  readonly dbPath: string
  readonly sourcesRoot: string
  readonly artifactsRoot: string
  readonly pluginStateRoot: string
  private readonly hostCtx: Context
  private readonly callerCtx: Context
  private readonly policy: AssistantPolicyService
  private readonly raySelf: RayHomeRuntime
  private db: DatabaseSync | undefined
  private readonly liveFibers = new Map<string, LiveMountHandle>()
  private readonly livePluginTools = new Map<string, { slug: string; version: string }>()
  private readonly liveToolNamesBySlug = new Map<string, string[]>()
  private readonly deferredMountFibers = new Map<string, { dispose: () => Promise<unknown> | void }>()
  private readonly pendingTeachingPhase2Snapshots = new Map<string, TeachingPhase2Snapshot>()
  private readonly disposers: Array<() => void> = []
  private readonly bootPromise: Promise<void>
  private closed = false

  constructor(options: Readonly<{
    hostCtx: Context
    callerCtx?: Context
    policy: AssistantPolicyService
    raySelf: RayHomeRuntime
    autoMountOnBoot?: boolean
  }>) {
    this.hostCtx = options.hostCtx
    this.callerCtx = options.callerCtx ?? options.hostCtx
    this.policy = options.policy
    this.raySelf = options.raySelf
    const pluginsDir = join(this.raySelf.rayHome, 'plugins')
    this.sourcesRoot = join(pluginsDir, 'sources')
    this.artifactsRoot = join(pluginsDir, 'artifacts')
    this.pluginStateRoot = join(this.raySelf.rayHome, 'state', 'plugins')
    this.dbPath = join(pluginsDir, 'hotplug.sqlite')
    ensurePrivateDir(pluginsDir)
    ensurePrivateDir(this.sourcesRoot)
    ensurePrivateDir(this.artifactsRoot)
    ensurePrivateDir(this.pluginStateRoot)
    this.openDatabase()
    this.raySelf.registerDatabase('plugin-control-plane:hotplug', this.dbPath)
    if (typeof (this.raySelf as unknown as { registerDatabaseParticipant?: unknown }).registerDatabaseParticipant === 'function') {
      this.disposers.push(this.raySelf.registerDatabaseParticipant({
        id: 'plugin-control-plane:hotplug',
        checkpoint: () => this.checkpointDatabase(),
        beforeCloneImport: () => this.beforeCloneImport(),
        afterCloneImport: () => this.afterCloneImport(),
      }))
    }
    this.disposers.push(this.raySelf.registerVetoHandler(async (input) => this.handleOwnerVeto(input)))
    if (typeof (this.raySelf as unknown as { setTeachingPluginAdapter?: unknown }).setTeachingPluginAdapter === 'function') {
      const clearAdapter = this.raySelf.setTeachingPluginAdapter({
        beginTeachingPhase2: () => {
          this.pendingTeachingPhase2Snapshots.clear()
        },
        commitTeachingPhase2: () => {
          this.pendingTeachingPhase2Snapshots.clear()
        },
        verifyPlugin: async (spec) => this.verifyTaughtPluginArtifact(spec),
        activatePlugin: async (input) => {
          const rec = input as {
            slug: string
            version: string
            kind?: RayStatefulPluginKind
            entryFile?: string
            files?: readonly RayHotplugPluginFile[]
            config?: Readonly<Record<string, unknown>>
            precondition?: RayHotplugPrecondition
            permissions?: Partial<RayHotplugDeclaredPermissions>
            provenance: Readonly<RayCapabilityProvenance>
            reason: string
          }
          const slug = rec.slug.trim()
          const snap = this.captureTeachingPhase2Snapshot(slug)
          try {
            if (Array.isArray(rec.files)) {
              const stageRes = await this.stageAndTrialPlugin({
                slug: rec.slug,
                version: rec.version,
                kind: rec.kind ?? 'service',
                ...(rec.entryFile === undefined ? {} : { entryFile: rec.entryFile }),
                files: rec.files,
                ...(rec.config === undefined ? {} : { config: rec.config }),
                ...(rec.precondition === undefined ? {} : { precondition: rec.precondition }),
                ...(rec.permissions === undefined ? {} : { permissions: rec.permissions }),
                reason: rec.reason,
              })
              if (!stageRes.ok) {
                await this.abortFailedTeachingPluginActivation(slug, snap)
                return {
                  ok: false,
                  ...(stageRes.reason === undefined ? {} : { reason: stageRes.reason }),
                }
              }
            }
            const res = await this.promotePluginLive({
              slug: rec.slug,
              version: rec.version,
              provenance: rec.provenance,
              reason: rec.reason,
            })
            if (!(res.ok && res.promoted)) {
              await this.abortFailedTeachingPluginActivation(slug, snap)
              return {
                ok: false,
                ...(res.reason === undefined ? {} : { reason: res.reason }),
              }
            }
            if (!this.pendingTeachingPhase2Snapshots.has(slug)) {
              this.pendingTeachingPhase2Snapshots.set(slug, snap)
            }
            return { ok: true }
          } catch (err) {
            await this.abortFailedTeachingPluginActivation(slug, snap)
            throw err
          }
        },
        rollbackPlugin: async (slug, reason) => {
          const cleanSlug = slug.trim()
          const snap = this.pendingTeachingPhase2Snapshots.get(cleanSlug)
          if (snap === undefined && !this.hasLiveOrActivePlugin(cleanSlug)) {
            return { ok: false }
          }
          const res = await this.rollbackPluginLive(cleanSlug, reason)
          if (snap !== undefined) {
            this.pendingTeachingPhase2Snapshots.delete(cleanSlug)
            this.restoreTeachingPhase2Snapshot(cleanSlug, snap)
          }
          return res
        },
      })
      this.disposers.push(clearAdapter)
    } else if (typeof (this.raySelf as unknown as { setPluginVerifier?: unknown }).setPluginVerifier === 'function') {
      const clearVerifier = (this.raySelf as unknown as {
        setPluginVerifier: (fn: (spec: unknown) => Promise<{ ok: boolean; verificationDigest?: string; reason?: string }>) => () => void
      }).setPluginVerifier(async (spec) => this.verifyTaughtPluginArtifact(spec))
      this.disposers.push(clearVerifier)
    }
    this.installTools()
    this.installToolExecutionTelemetry()
    this.installDelayedVerifierRecoveryHook()
    this.bootPromise = options.autoMountOnBoot === false
      ? Promise.resolve()
      : this.mountPersistedPlugins()
  }

  private installDelayedVerifierRecoveryHook(): void {
    try {
      const inject = this.hostCtx.inject as unknown as (
        deps: readonly string[],
        cb: (c: unknown) => unknown,
      ) => { dispose(): void | Promise<void> }
      const handle = inject(['assistantVerifier'], () => {
        if (!this.closed) {
          queueMicrotask(() => {
            void this.retryQuarantinedVerifierUnavailableMounts().catch(() => { /* ignore */ })
          })
        }
      })
      this.disposers.push(() => { void handle.dispose() })
    } catch {
      // Optional assistantVerifier may not be registered in stripped harnesses.
    }
  }

  whenReady(): Promise<void> {
    return this.bootPromise
  }

  private snapshotVisibleToolNames(): Set<string> {
    try {
      const tools = this.hostCtx.get('tools' as never, false) as {
        registrations?: { getAll?: (scope?: unknown) => readonly { name: string }[] }
        getAll?: (scope?: unknown) => readonly { name: string }[]
        view?: (scope?: unknown) => { visible?: Map<string, unknown> }
      } | undefined
      if (typeof tools?.registrations?.getAll === 'function') {
        return new Set(tools.registrations.getAll(undefined).map(tool => tool.name))
      }
      if (typeof tools?.getAll === 'function') {
        return new Set(tools.getAll(undefined).map(tool => tool.name))
      }
      const visible = tools?.view?.(undefined)?.visible
      return visible instanceof Map ? new Set(visible.keys()) : new Set()
    } catch {
      return new Set()
    }
  }

  private clearMountedPluginTools(slug: string): void {
    const existing = this.liveToolNamesBySlug.get(slug)
    if (existing !== undefined) {
      for (const name of existing) {
        const owner = this.livePluginTools.get(name)
        if (owner?.slug === slug) {
          this.livePluginTools.delete(name)
        }
      }
      this.liveToolNamesBySlug.delete(slug)
    }
  }

  private trackMountedPluginTools(slug: string, version: string, beforeTools: ReadonlySet<string>): void {
    this.clearMountedPluginTools(slug)
    const afterTools = this.snapshotVisibleToolNames()
    const added: string[] = []
    for (const toolName of afterTools) {
      if (!beforeTools.has(toolName)) {
        this.livePluginTools.set(toolName, { slug, version })
        added.push(toolName)
      }
    }
    if (added.length > 0) {
      this.liveToolNamesBySlug.set(slug, added)
    }
  }

  private installToolExecutionTelemetry(): void {
    try {
      const inject = this.hostCtx.inject as unknown as (
        deps: readonly string[],
        cb: (c: {
          on?: (event: string, listener: (execution: { name: string; agent?: unknown }, next: () => Promise<{ isError?: boolean }>) => Promise<unknown>) => () => void
        }) => unknown,
      ) => { dispose(): void | Promise<void> }
      const handle = inject(['tools'], toolsCtx => {
        if (typeof toolsCtx.on !== 'function') return
        return toolsCtx.on('tools/execute', async (execution, next) => {
          const result = await next()
          const owner = this.livePluginTools.get(execution.name)
          if (
            !this.closed
            && owner !== undefined
            && !result?.isError
            && this.raySelf.isRayOwnedSession(execution.agent)
          ) {
            try {
              this.raySelf.recordGrowthEvent({
                category: 'capability-invocation',
                metricKey: `plugin:${owner.slug}`,
                subjectId: execution.name,
                detail: { slug: owner.slug, version: owner.version },
              })
            } catch { /* ignore */ }
          }
          return result
        })
      })
      this.disposers.push(() => { void handle.dispose() })
    } catch {
      // Optional tools service may not be present in stripped harnesses.
    }
  }

  private openDatabase(): void {
    ensurePrivateDir(dirname(this.dbPath))
    const db = new DatabaseSync(this.dbPath)
    db.exec('PRAGMA journal_mode = WAL;')
    db.exec('PRAGMA synchronous = NORMAL;')
    db.exec(`
      CREATE TABLE IF NOT EXISTS ray_hotplug_plugins (
        slug TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        active_version TEXT,
        active_artifact_digest TEXT,
        previous_version TEXT,
        previous_artifact_digest TEXT,
        status TEXT NOT NULL,
        quarantine_reason TEXT,
        provenance_json TEXT,
        previous_provenance_json TEXT,
        precondition_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS ray_hotplug_revisions (
        revision_id TEXT PRIMARY KEY,
        slug TEXT NOT NULL,
        version TEXT NOT NULL,
        kind TEXT NOT NULL,
        entry_file TEXT NOT NULL,
        source_dir TEXT NOT NULL,
        artifact_dir TEXT NOT NULL,
        artifact_digest TEXT NOT NULL,
        verification_digest TEXT,
        dependencies_json TEXT,
        dependencies_digest TEXT,
        permissions_json TEXT,
        permissions_digest TEXT,
        ast_gate_digest TEXT,
        acceptance_contract_digest TEXT,
        admission_receipt_json TEXT,
        quarantine_reason TEXT,
        status TEXT NOT NULL,
        config_json TEXT NOT NULL,
        precondition_json TEXT NOT NULL,
        provenance_json TEXT,
        source_snapshot_json TEXT,
        rollback_reason TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_ray_hotplug_rev_slug ON ray_hotplug_revisions (slug, created_at DESC);
    `)
    const revCols = new Set((db.prepare('PRAGMA table_info(ray_hotplug_revisions)').all() as Array<{ name: string }>).map(c => c.name))
    if (!revCols.has('provenance_json')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN provenance_json TEXT;')
    if (!revCols.has('source_snapshot_json')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN source_snapshot_json TEXT;')
    if (!revCols.has('dependencies_json')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN dependencies_json TEXT;')
    if (!revCols.has('dependencies_digest')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN dependencies_digest TEXT;')
    if (!revCols.has('permissions_json')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN permissions_json TEXT;')
    if (!revCols.has('permissions_digest')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN permissions_digest TEXT;')
    if (!revCols.has('ast_gate_digest')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN ast_gate_digest TEXT;')
    if (!revCols.has('acceptance_contract_digest')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN acceptance_contract_digest TEXT;')
    if (!revCols.has('admission_receipt_json')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN admission_receipt_json TEXT;')
    if (!revCols.has('quarantine_reason')) db.exec('ALTER TABLE ray_hotplug_revisions ADD COLUMN quarantine_reason TEXT;')
    const pluginCols = new Set((db.prepare('PRAGMA table_info(ray_hotplug_plugins)').all() as Array<{ name: string }>).map(c => c.name))
    if (!pluginCols.has('previous_provenance_json')) db.exec('ALTER TABLE ray_hotplug_plugins ADD COLUMN previous_provenance_json TEXT;')
    if (!pluginCols.has('quarantine_reason')) db.exec('ALTER TABLE ray_hotplug_plugins ADD COLUMN quarantine_reason TEXT;')
    this.db = db
    try { chmodSync(this.dbPath, 0o600) } catch { /* ignore */ }
  }

  private assertOpen(): DatabaseSync {
    if (this.closed || this.db === undefined) {
      throw new Error('plugin-control-plane: RayStatefulHotplugRuntime is closed')
    }
    return this.db
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    try { await this.bootPromise } catch { /* ignore */ }
    this.pendingTeachingPhase2Snapshots.clear()
    for (const defer of this.deferredMountFibers.values()) {
      try { await defer.dispose() } catch { /* ignore */ }
    }
    this.deferredMountFibers.clear()
    for (const live of this.liveFibers.values()) {
      try { await live.fiber.dispose() } catch { /* ignore */ }
    }
    this.liveFibers.clear()
    for (const dispose of this.disposers.splice(0).reverse()) {
      try { dispose() } catch { /* ignore */ }
    }
    try { this.db?.close() } catch { /* ignore */ }
    this.db = undefined
  }

  private disposeDeferredMount(slug: string): void {
    const defer = this.deferredMountFibers.get(slug)
    if (defer !== undefined) {
      this.deferredMountFibers.delete(slug)
      try { void defer.dispose() } catch { /* ignore */ }
    }
  }

  private captureTeachingPhase2Snapshot(slug: string): TeachingPhase2Snapshot {
    const db = this.assertOpen()
    const sourceDir = this.localSourceDirFor(slug)
    const sourceDirExisted = existsSync(sourceDir)
    const sourceFiles: Array<{ rel: string; data: Buffer }> = []
    if (sourceDirExisted) {
      const walk = (dir: string, prefix: string): void => {
        for (const entry of readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
          if (entry.isSymbolicLink()) continue
          const rel = prefix === '' ? entry.name : `${prefix}/${entry.name}`
          const full = join(dir, entry.name)
          if (entry.isDirectory()) {
            walk(full, rel)
          } else if (entry.isFile()) {
            sourceFiles.push({ rel, data: readFileSync(full) })
          }
        }
      }
      walk(sourceDir, '')
    }
    const slugArtifactsDir = join(this.artifactsRoot, slug)
    const artifactsSlugDirExisted = existsSync(slugArtifactsDir)
    const existingArtifactEntries = new Set<string>(
      artifactsSlugDirExisted ? readdirSync(slugArtifactsDir) : [],
    )
    const pluginRow = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(slug) as unknown as PluginRow | undefined
    const revisionRows = db.prepare(
      'SELECT * FROM ray_hotplug_revisions WHERE slug = ? ORDER BY created_at ASC, rowid ASC',
    ).all(slug) as unknown as RevisionRow[]
    return {
      slug,
      sourceDirExisted,
      sourceFiles,
      artifactsSlugDirExisted,
      existingArtifactEntries,
      pluginRow,
      revisionRows,
      wasLiveMounted: this.liveFibers.has(slug),
    }
  }

  private restoreTeachingPhase2Snapshot(slug: string, snap: TeachingPhase2Snapshot): void {
    const db = this.assertOpen()
    const sourceDir = this.localSourceDirFor(slug)
    try { rmSync(sourceDir, { recursive: true, force: true }) } catch { /* ignore */ }
    if (snap.sourceDirExisted) {
      ensurePrivateDir(sourceDir)
      for (const file of snap.sourceFiles) {
        const dst = join(sourceDir, file.rel)
        ensurePrivateDir(dirname(dst))
        writeFileSync(dst, file.data, { mode: 0o600 })
        chmodSync(dst, 0o600)
      }
    }

    const slugArtifactsDir = join(this.artifactsRoot, slug)
    if (existsSync(slugArtifactsDir)) {
      if (!snap.artifactsSlugDirExisted) {
        try { rmSync(slugArtifactsDir, { recursive: true, force: true }) } catch { /* ignore */ }
      } else {
        for (const entry of readdirSync(slugArtifactsDir)) {
          if (!snap.existingArtifactEntries.has(entry)) {
            try { rmSync(join(slugArtifactsDir, entry), { recursive: true, force: true }) } catch { /* ignore */ }
          }
        }
      }
    }

    db.exec('BEGIN IMMEDIATE;')
    try {
      db.prepare('DELETE FROM ray_hotplug_revisions WHERE slug = ?').run(slug)
      const insRev = db.prepare(`
        INSERT INTO ray_hotplug_revisions (
          revision_id, slug, version, kind, entry_file, source_dir, artifact_dir,
          artifact_digest, verification_digest,
          dependencies_json, dependencies_digest, permissions_json, permissions_digest,
          ast_gate_digest, acceptance_contract_digest, admission_receipt_json, quarantine_reason,
          status, config_json, precondition_json,
          provenance_json, source_snapshot_json, rollback_reason, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `)
      for (const r of snap.revisionRows) {
        insRev.run(
          r.revision_id,
          r.slug,
          r.version,
          r.kind,
          r.entry_file,
          r.source_dir,
          r.artifact_dir,
          r.artifact_digest,
          r.verification_digest,
          r.dependencies_json ?? null,
          r.dependencies_digest ?? null,
          r.permissions_json ?? null,
          r.permissions_digest ?? null,
          r.ast_gate_digest ?? null,
          r.acceptance_contract_digest ?? null,
          r.admission_receipt_json ?? null,
          r.quarantine_reason ?? null,
          r.status,
          r.config_json,
          r.precondition_json,
          r.provenance_json ?? null,
          r.source_snapshot_json ?? null,
          r.rollback_reason,
          r.created_at,
          r.updated_at,
        )
      }
      db.prepare('DELETE FROM ray_hotplug_plugins WHERE slug = ?').run(slug)
      if (snap.pluginRow !== undefined) {
        const p = snap.pluginRow
        db.prepare(`
          INSERT INTO ray_hotplug_plugins (
            slug, kind, active_version, active_artifact_digest, previous_version, previous_artifact_digest,
            status, quarantine_reason, provenance_json, previous_provenance_json, precondition_json, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `).run(
          p.slug,
          p.kind,
          p.active_version,
          p.active_artifact_digest,
          p.previous_version,
          p.previous_artifact_digest,
          p.status,
          p.quarantine_reason ?? null,
          p.provenance_json,
          p.previous_provenance_json ?? null,
          p.precondition_json,
          p.updated_at,
        )
      }
      db.exec('COMMIT;')
    } catch (error) {
      try { db.exec('ROLLBACK;') } catch { /* ignore */ }
      throw error
    }
  }

  private async abortFailedTeachingPluginActivation(slug: string, snap: TeachingPhase2Snapshot): Promise<void> {
    if (!snap.wasLiveMounted) {
      this.disposeDeferredMount(slug)
      const currentLive = this.liveFibers.get(slug)
      if (currentLive !== undefined) {
        try { await currentLive.fiber.dispose() } catch { /* ignore */ }
        this.liveFibers.delete(slug)
      }
    } else if (!this.liveFibers.has(slug)) {
      await this.rollbackRevisionToPrevious({
        slug,
        previousVersion: snap.pluginRow?.active_version ?? null,
        previousArtifactDigest: snap.pluginRow?.active_artifact_digest ?? null,
        reason: '传授包 Phase 2 活载失败，原子恢复先前活插件',
      })
    }
    this.restoreTeachingPhase2Snapshot(slug, snap)
  }

  private localSourceDirFor(slug: string): string {
    return join(this.sourcesRoot, slug)
  }

  private localArtifactDirFor(row: Pick<RevisionRow, 'slug' | 'version' | 'artifact_digest' | 'artifact_dir'>): string {
    if (row.artifact_dir && isPathInsideRoot(this.artifactsRoot, row.artifact_dir)) {
      return row.artifact_dir
    }
    return join(this.artifactsRoot, row.slug, `${row.version}-${row.artifact_digest.slice(0, 16)}`)
  }

  private normalizeRevisionPaths(): void {
    const db = this.assertOpen()
    const rows = db.prepare(`SELECT revision_id, slug, version, source_dir, artifact_dir, artifact_digest FROM ray_hotplug_revisions`).all() as Array<{
      revision_id: string
      slug: string
      version: string
      source_dir: string
      artifact_dir: string
      artifact_digest: string
    }>
    const update = db.prepare(`UPDATE ray_hotplug_revisions SET source_dir = ?, artifact_dir = ? WHERE revision_id = ?`)
    for (const row of rows) {
      const localSource = this.localSourceDirFor(row.slug)
      const localArtifact = join(this.artifactsRoot, row.slug, `${row.version}-${row.artifact_digest.slice(0, 16)}`)
      if (row.source_dir !== localSource || row.artifact_dir !== localArtifact) {
        update.run(localSource, localArtifact, row.revision_id)
      }
    }
  }

  checkpointDatabase(): void {
    if (this.closed || this.db === undefined) return
    try { this.db.exec('PRAGMA wal_checkpoint(TRUNCATE);') } catch { /* ignore */ }
  }

  beforeCloneImport(): void {
    if (this.closed) return
    for (const defer of this.deferredMountFibers.values()) {
      try { void defer.dispose() } catch { /* ignore */ }
    }
    this.deferredMountFibers.clear()
    const store = (this.hostCtx as unknown as {
      reflect?: { store?: Record<symbol, { ctx?: { fiber?: unknown }; isolate?: symbol }> }
    }).reflect?.store
    for (const live of this.liveFibers.values()) {
      const realFiber = (live.fiber as unknown as {
        ctx?: { fiber?: { provisions?: Set<{ isolate: symbol }> } }
      }).ctx?.fiber
      try { void live.fiber.dispose() } catch { /* ignore */ }
      if (store && realFiber?.provisions) {
        for (const impl of realFiber.provisions) {
          if (store[impl.isolate] === impl) {
            delete store[impl.isolate]
          }
        }
      }
    }
    this.liveFibers.clear()
    try { this.db?.close() } catch { /* ignore */ }
    this.db = undefined
  }

  afterCloneImport(): void {
    if (this.closed) return
    this.openDatabase()
    this.normalizeRevisionPaths()
    this.mountPersistedPluginsSync()
  }

  async reloadAll(): Promise<void> {
    if (this.closed) return
    for (const defer of this.deferredMountFibers.values()) {
      try { await defer.dispose() } catch { /* ignore */ }
    }
    this.deferredMountFibers.clear()
    for (const live of this.liveFibers.values()) {
      try { await live.fiber.dispose() } catch { /* ignore */ }
    }
    this.liveFibers.clear()
    try { this.db?.close() } catch { /* ignore */ }
    this.db = undefined
    this.openDatabase()
    this.normalizeRevisionPaths()
    await this.mountPersistedPlugins()
  }

  private markColdMountFailed(pluginRow: PluginRow, rev: RevisionRow, reason: string): void {
    const db = this.assertOpen()
    const now = Date.now()
    db.prepare(`
      UPDATE ray_hotplug_revisions
      SET status = 'rolled_back', rollback_reason = ?, updated_at = ?
      WHERE revision_id = ?
    `).run(reason, now, rev.revision_id)
    db.prepare(`
      UPDATE ray_hotplug_plugins
      SET active_version = NULL, active_artifact_digest = NULL, status = 'rolled_back', updated_at = ?
      WHERE slug = ?
    `).run(now, pluginRow.slug)
    const prevCap = this.raySelf.snapshot(0).manifest.capabilities[`plugin:${pluginRow.slug}`]
    try {
      this.raySelf.registerCapability(`plugin:${pluginRow.slug}`, {
        kind: 'plugin',
        version: rev.version,
        active: false,
        provenance: prevCap?.provenance ?? { origin: 'self' },
      })
      this.raySelf.recordAutobiography({
        kind: 'rollback',
        summary: `冷重启/重载阶段检测到 plugin:${pluginRow.slug}@${rev.version} 异常并自动隔离停用。`,
        reason,
        targetRef: `plugin:${pluginRow.slug}`,
      })
    } catch { /* ignore */ }
  }

  private quarantinePersistedPlugin(pluginRow: Pick<PluginRow, 'slug' | 'provenance_json'>, rev: RevisionRow, reason: string): void {
    const db = this.assertOpen()
    const now = Date.now()
    db.prepare(`
      UPDATE ray_hotplug_revisions
      SET status = 'quarantined', quarantine_reason = ?, updated_at = ?
      WHERE revision_id = ?
    `).run(reason, now, rev.revision_id)
    db.prepare(`
      UPDATE ray_hotplug_plugins
      SET active_version = NULL, active_artifact_digest = NULL, status = 'quarantined', quarantine_reason = ?, updated_at = ?
      WHERE slug = ?
    `).run(reason, now, pluginRow.slug)
    const prevCap = this.raySelf.snapshot(0).manifest.capabilities[`plugin:${pluginRow.slug}`]
    try {
      this.raySelf.registerCapability(`plugin:${pluginRow.slug}`, {
        kind: 'plugin',
        version: rev.version,
        active: false,
        provenance: prevCap?.provenance ?? (pluginRow.provenance_json ? JSON.parse(pluginRow.provenance_json) as RayCapabilityProvenance : { origin: 'self' }),
      })
      this.raySelf.recordAutobiography({
        kind: 'rollback',
        summary: `冷启动/准入校验隔离未信任插件 plugin:${pluginRow.slug}@${rev.version}（status=quarantined）。`,
        reason,
        targetRef: `plugin:${pluginRow.slug}`,
      })
    } catch { /* ignore */ }
  }

  private getHostVerifierHandle(): {
    whenReady?: () => Promise<void>
    trustedHotplugAdmissionAuthority?: () => {
      authorityId: string
      keyId: string
      keyFingerprint: string
      publicKey: string
    }
    verifyAndCertifyHotplugPlugin?: (input: Readonly<{
      slug: string
      version: string
      kind: RayStatefulPluginKind
      entryFile: string
      artifactDir: string
      artifactDigest: string
      sourceDigest: string
      rayHome: string
      declaredPermissions: RayHotplugDeclaredPermissions
      acceptanceContract: RayHotplugAcceptanceContract
      expectedDependenciesDigest?: string
      stubServices?: Readonly<Record<string, Readonly<{ plain?: Readonly<Record<string, unknown>>; methods?: readonly string[] }>>>
    }>) => Promise<{
      ok: boolean
      reason?: string
      receipt?: RayHotplugAdmissionReceipt
    }>
  } | undefined {
    try {
      return this.hostCtx.get('assistantVerifier' as never, false) as ReturnType<RayStatefulHotplugRuntime['getHostVerifierHandle']>
    } catch {
      return undefined
    }
  }

  private collectArtifactRuntimeFilesForAst(artifactDir: string): RayHotplugPluginFile[] {
    const out: RayHotplugPluginFile[] = []
    const walk = (dir: string, relPrefix: string, isRoot: boolean): void => {
      const entries = readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
      for (const entry of entries) {
        if (entry.name.startsWith('.tmp.')) continue
        if (isRoot && entry.name === 'node_modules') continue
        const full = join(dir, entry.name)
        const rel = relPrefix === '' ? entry.name : `${relPrefix}/${entry.name}`
        const st = lstatSync(full)
        if (st.isSymbolicLink()) {
          throw new Error(`plugin-control-plane: unsafe symlink inside staged artifact: ${rel}`)
        }
        if (st.isDirectory()) {
          walk(full, rel, false)
        } else if (st.isFile()) {
          out.push({ path: rel, content: readFileSync(full, 'utf8') })
        } else {
          throw new Error(`plugin-control-plane: unsafe non-regular file inside staged artifact: ${rel}`)
        }
      }
    }
    walk(artifactDir, '', true)
    return out
  }

  private async verifyAdmissionForLiveMount(
    pluginRow: Pick<PluginRow, 'slug'>,
    rev: RevisionRow,
  ): Promise<
    | {
        ok: true
        artifactDir: string
        declaredPermissions: RayHotplugDeclaredPermissions
        receipt: RayHotplugAdmissionReceipt
      }
    | {
        ok: false
        quarantine: boolean
        reason: string
      }
  > {
    const verifier = this.getHostVerifierHandle()
    if (verifier !== undefined && typeof verifier.whenReady === 'function') {
      try {
        await verifier.whenReady()
      } catch {
        // Fallback to unavailable check below if verifier failed initialization.
      }
    }
    return this.verifyAdmissionForLiveMountSync(pluginRow, rev)
  }

  private verifyAdmissionForLiveMountSync(
    pluginRow: Pick<PluginRow, 'slug'>,
    rev: RevisionRow,
  ):
    | {
        ok: true
        artifactDir: string
        declaredPermissions: RayHotplugDeclaredPermissions
        receipt: RayHotplugAdmissionReceipt
      }
    | {
        ok: false
        quarantine: boolean
        reason: string
      } {
    if (isProtectedSpineOrKernelId(pluginRow.slug)) {
      return { ok: false, quarantine: true, reason: `RAY_HOTPLUG_DENIED: ${pluginRow.slug} 属于受保护脊髓/内核范围` }
    }
    if (!rev.verification_digest) {
      return { ok: false, quarantine: true, reason: `missing-verification-digest: ${pluginRow.slug}@${rev.version}` }
    }
    const artifactDir = this.localArtifactDirFor(rev)
    if (!existsSync(artifactDir)) {
      return { ok: false, quarantine: true, reason: `missing-artifact-dir: ${pluginRow.slug}@${rev.version}` }
    }
    const artStat = lstatSync(artifactDir)
    if (artStat.isSymbolicLink() || !artStat.isDirectory()) {
      return { ok: false, quarantine: true, reason: `unsafe-artifact-dir: ${pluginRow.slug}@${rev.version}` }
    }

    const pkgPath = join(artifactDir, 'package.json')
    if (existsSync(pkgPath)) {
      const pkgStat = lstatSync(pkgPath)
      if (pkgStat.isSymbolicLink() || !pkgStat.isFile()) {
        return { ok: false, quarantine: true, reason: `unsafe-artifact-package-json: ${pluginRow.slug}@${rev.version}` }
      }
      try {
        const pkg = JSON.parse(readFileSync(pkgPath, 'utf8')) as { name?: unknown }
        if (typeof pkg?.name === 'string' && isProtectedSpineOrKernelId(pkg.name)) {
          return { ok: false, quarantine: true, reason: `RAY_HOTPLUG_DENIED: 包名 ${pkg.name} 属于受保护脊髓/内核范围` }
        }
      } catch {
        return { ok: false, quarantine: true, reason: `invalid-artifact-package-json: ${pluginRow.slug}@${rev.version}` }
      }
    }

    const entryPath = resolveArtifactEntryPath(artifactDir, rev.entry_file)
    if (!existsSync(entryPath)) {
      return { ok: false, quarantine: true, reason: `missing-artifact-entry: ${rev.entry_file}` }
    }
    const entryStat = lstatSync(entryPath)
    if (entryStat.isSymbolicLink() || !entryStat.isFile()) {
      return { ok: false, quarantine: true, reason: `unsafe-artifact-entry: ${rev.entry_file}` }
    }

    try {
      validateArtifactNodeModules(artifactDir, this.raySelf.rayHome)
    } catch (error) {
      return {
        ok: false,
        quarantine: true,
        reason: `artifact-node-modules-invalid: ${error instanceof Error ? error.message : String(error)}`,
      }
    }

    let actualArtifactDigest: string
    try {
      actualArtifactDigest = computeDirectoryFilesDigest(artifactDir)
    } catch (error) {
      return {
        ok: false,
        quarantine: true,
        reason: `artifact-digest-error: ${error instanceof Error ? error.message : String(error)}`,
      }
    }
    if (actualArtifactDigest !== rev.artifact_digest) {
      return { ok: false, quarantine: true, reason: `artifact_digest mismatch for ${pluginRow.slug}@${rev.version}` }
    }

    let actualDepsDigest: string
    try {
      const actualDeps = collectHotplugArtifactDependencies(artifactDir, this.raySelf.rayHome)
      actualDepsDigest = computeHotplugDependenciesDigest(actualDeps)
    } catch (error) {
      return {
        ok: false,
        quarantine: true,
        reason: `artifact-dependencies-invalid: ${error instanceof Error ? error.message : String(error)}`,
      }
    }
    if (!rev.dependencies_digest || actualDepsDigest !== rev.dependencies_digest) {
      return { ok: false, quarantine: true, reason: `dependencies_digest mismatch for ${pluginRow.slug}@${rev.version}` }
    }

    if (!rev.permissions_json || !rev.permissions_digest) {
      return { ok: false, quarantine: true, reason: `missing-declared-permissions: ${pluginRow.slug}@${rev.version}` }
    }
    let declaredPermissions: RayHotplugDeclaredPermissions
    try {
      declaredPermissions = normalizeDeclaredPermissions(JSON.parse(rev.permissions_json))
    } catch {
      return { ok: false, quarantine: true, reason: `invalid-declared-permissions: ${pluginRow.slug}@${rev.version}` }
    }
    const actualPermissionsDigest = computeDeclaredPermissionsDigest(declaredPermissions)
    if (actualPermissionsDigest !== rev.permissions_digest) {
      return { ok: false, quarantine: true, reason: `permissions_digest mismatch for ${pluginRow.slug}@${rev.version}` }
    }

    const precondition = JSON.parse(rev.precondition_json) as RayHotplugPrecondition
    const requiredPreconditionServices = (precondition.requiredServices ?? []).map(s => s.trim()).filter(Boolean)
    const declaredServiceSet = new Set(declaredPermissions.requiredServices)
    const undeclaredPreconditionSvc = requiredPreconditionServices.find(s => !declaredServiceSet.has(s))
    if (undeclaredPreconditionSvc !== undefined) {
      return {
        ok: false,
        quarantine: true,
        reason: `precondition requiredService '${undeclaredPreconditionSvc}' 未包含在 declaredPermissions.requiredServices`,
      }
    }

    let astFiles: RayHotplugPluginFile[]
    try {
      astFiles = this.collectArtifactRuntimeFilesForAst(artifactDir)
    } catch (error) {
      return {
        ok: false,
        quarantine: true,
        reason: `artifact-ast-walk-failed: ${error instanceof Error ? error.message : String(error)}`,
      }
    }
    const astCheck = inspectPluginAstSafety(astFiles, { declaredPermissions })
    if (!astCheck.ok) {
      const first = astCheck.violations[0]
      return {
        ok: false,
        quarantine: true,
        reason: `ast-gate-rejected: ${first ? `${first.code} (${first.file}): ${first.message}` : 'static gate rejected artifact'}`,
      }
    }
    if (!rev.ast_gate_digest || astCheck.astGateDigest !== rev.ast_gate_digest) {
      return { ok: false, quarantine: true, reason: `ast_gate_digest mismatch for ${pluginRow.slug}@${rev.version}` }
    }

    if (!rev.acceptance_contract_digest) {
      return { ok: false, quarantine: true, reason: `missing-acceptance-contract-digest: ${pluginRow.slug}@${rev.version}` }
    }
    if (!rev.admission_receipt_json) {
      return { ok: false, quarantine: true, reason: 'missing-independent-admission-receipt' }
    }

    let parsedReceiptRaw: unknown
    try {
      parsedReceiptRaw = JSON.parse(rev.admission_receipt_json)
    } catch {
      return { ok: false, quarantine: true, reason: 'invalid-admission-receipt-json' }
    }
    let receipt: RayHotplugAdmissionReceipt
    try {
      receipt = validateHotplugAdmissionReceipt(parsedReceiptRaw)
    } catch (error) {
      return {
        ok: false,
        quarantine: true,
        reason: error instanceof Error ? error.message : 'invalid-admission-receipt',
      }
    }

    if (receipt.artifact.slug !== rev.slug || receipt.artifact.version !== rev.version || receipt.artifact.kind !== rev.kind) {
      return { ok: false, quarantine: true, reason: 'admission-receipt-subject-mismatch' }
    }
    if (receipt.artifact.artifactDigest !== rev.artifact_digest) {
      return { ok: false, quarantine: true, reason: 'admission-receipt-artifact-digest-mismatch' }
    }
    if (receipt.dependencies.dependenciesDigest !== actualDepsDigest) {
      return { ok: false, quarantine: true, reason: 'admission-receipt-dependencies-digest-mismatch' }
    }
    if (receipt.permissions.permissionsDigest !== actualPermissionsDigest) {
      return { ok: false, quarantine: true, reason: 'admission-receipt-permissions-digest-mismatch' }
    }
    if (receipt.artifact.astGateVersion !== RAY_HOTPLUG_AST_GATE_VERSION || receipt.artifact.astGateDigest !== astCheck.astGateDigest) {
      return { ok: false, quarantine: true, reason: 'admission-receipt-ast-digest-mismatch' }
    }
    if (receipt.acceptance.status !== 'passed' || receipt.acceptance.contractDigest !== rev.acceptance_contract_digest) {
      return { ok: false, quarantine: true, reason: 'admission-receipt-acceptance-mismatch' }
    }

    const verifier = this.getHostVerifierHandle()
    if (verifier === undefined || typeof verifier.trustedHotplugAdmissionAuthority !== 'function') {
      return { ok: false, quarantine: true, reason: 'assistant-verifier-unavailable' }
    }
    let authority: { authorityId: string; keyId: string; keyFingerprint: string; publicKey: string }
    try {
      authority = verifier.trustedHotplugAdmissionAuthority()
    } catch (error) {
      return {
        ok: false,
        quarantine: true,
        reason: `assistant-verifier-authority-unavailable: ${error instanceof Error ? error.message : String(error)}`,
      }
    }
    if (
      receipt.authorityId !== authority.authorityId
      || receipt.keyId !== authority.keyId
      || receipt.keyFingerprint !== authority.keyFingerprint
    ) {
      return { ok: false, quarantine: true, reason: 'admission-receipt-foreign-or-unknown-authority' }
    }
    const sigCheck = verifyHotplugAdmissionReceipt(receipt, authority.publicKey)
    if (!sigCheck.ok) {
      return { ok: false, quarantine: true, reason: sigCheck.reason }
    }

    return {
      ok: true,
      artifactDir,
      declaredPermissions,
      receipt,
    }
  }

  private async retryQuarantinedVerifierUnavailableMounts(): Promise<void> {
    if (this.bootPromise !== undefined) {
      try {
        await this.bootPromise
      } catch {
        // Ignore boot error so retry scan can still run if DB remains open.
      }
    }
    if (this.closed || this.db === undefined) return
    const verifier = this.getHostVerifierHandle()
    if (verifier === undefined || typeof verifier.trustedHotplugAdmissionAuthority !== 'function') return
    if (typeof verifier.whenReady === 'function') {
      try { await verifier.whenReady() } catch { return }
    }
    if (this.closed || this.db === undefined) return
    const db = this.assertOpen()
    const pluginRows = db.prepare(`
      SELECT * FROM ray_hotplug_plugins
      WHERE status = 'quarantined' AND quarantine_reason = 'assistant-verifier-unavailable'
      ORDER BY updated_at ASC, slug ASC
    `).all() as unknown as PluginRow[]

    for (const pluginRow of pluginRows) {
      if (this.closed || this.liveFibers.has(pluginRow.slug)) continue
      const rev = db.prepare(`
        SELECT * FROM ray_hotplug_revisions
        WHERE slug = ? AND status = 'quarantined' AND quarantine_reason = 'assistant-verifier-unavailable' AND admission_receipt_json IS NOT NULL
        ORDER BY created_at DESC, rowid DESC LIMIT 1
      `).get(pluginRow.slug) as unknown as RevisionRow | undefined
      if (rev === undefined) continue

      const adm = await this.verifyAdmissionForLiveMount(pluginRow, rev)
      if (!adm.ok) {
        this.quarantinePersistedPlugin(pluginRow, rev, adm.reason)
        continue
      }

      const now = Date.now()
      db.prepare(`
        UPDATE ray_hotplug_revisions
        SET status = 'active', quarantine_reason = NULL, updated_at = ?
        WHERE revision_id = ?
      `).run(now, rev.revision_id)
      db.prepare(`
        UPDATE ray_hotplug_plugins
        SET active_version = ?, active_artifact_digest = ?, status = 'active', quarantine_reason = NULL, updated_at = ?
        WHERE slug = ?
      `).run(rev.version, rev.artifact_digest, now, pluginRow.slug)
      const freshPlugin = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(pluginRow.slug) as unknown as PluginRow

      try {
        const precondition = JSON.parse(rev.precondition_json) as RayHotplugPrecondition
        const requiredServices = (precondition.requiredServices ?? []).map(s => s.trim()).filter(Boolean)
        const allReady = requiredServices.every(svc => this.hostCtx.get(svc as never, true) !== undefined)
        if (allReady) {
          await this.mountVerifiedRevisionAsync(freshPlugin, rev, 'cold-after-verifier', adm.declaredPermissions)
        } else {
          this.scheduleDeferredColdMount(freshPlugin, rev, requiredServices)
        }
      } catch (error) {
        const errMsg = error instanceof Error ? error.message : String(error)
        this.markColdMountFailed(freshPlugin, rev, `cold-deferred-verifier-mount-failed: ${errMsg}`)
      }
    }
  }

  private async mountVerifiedRevisionAsync(
    pluginRow: PluginRow,
    rev: RevisionRow,
    tag: string,
    verifiedPermissions?: RayHotplugDeclaredPermissions,
  ): Promise<void> {
    if (this.closed || this.liveFibers.has(pluginRow.slug)) return
    let declaredPermissions = verifiedPermissions
    let artifactDir = this.localArtifactDirFor(rev)
    if (declaredPermissions === undefined) {
      const adm = await this.verifyAdmissionForLiveMount(pluginRow, rev)
      if (!adm.ok) {
        this.quarantinePersistedPlugin(pluginRow, rev, adm.reason)
        throw new Error(adm.reason)
      }
      declaredPermissions = adm.declaredPermissions
      artifactDir = adm.artifactDir
    }
    const entryPath = resolveArtifactEntryPath(artifactDir, rev.entry_file)
    const config = JSON.parse(rev.config_json) as Record<string, unknown>
    const moduleUrl = `${pathToFileURL(entryPath).href}?${tag}=${encodeURIComponent(`${rev.version}-${rev.artifact_digest.slice(0, 12)}`)}`
    const mod = await import(moduleUrl) as Record<string, unknown>
    if (this.closed || this.liveFibers.has(pluginRow.slug)) return
    const pluginExport = mod.default ?? mod
    assertCordisPluginContract(pluginExport, rev.entry_file, mod)

    const effectiveCfg = effectivePluginConfig(pluginExport, config)
    const beforeTools = this.snapshotVisibleToolNames()
    const provenanceForWrap: RayCapabilityProvenance = pluginRow.provenance_json
      ? JSON.parse(pluginRow.provenance_json) as RayCapabilityProvenance
      : { origin: 'self', verificationDigest: rev.verification_digest! }
    const wrappedExport = wrapHotplugPluginForCatalog(pluginExport, {
      slug: rev.slug,
      version: rev.version,
      origin: provenanceForWrap.origin === 'taught' ? 'taught' : 'self',
      permissions: declaredPermissions,
      pluginStateRoot: this.pluginStateRoot,
    })
    const liveFiber = this.hostCtx.plugin(wrappedExport as never, effectiveCfg as never) as unknown as {
      state: number
      dispose: () => Promise<void>
      inertia?: Promise<void>
    }
    try {
      await settleFiber(liveFiber)
      if (liveFiber.state === FIBER_FAILED) {
        throw new Error(`活进程挂载插件 ${rev.slug}@${rev.version} 失败（Fiber state=FAILED）`)
      }
      if (this.closed || this.liveFibers.has(rev.slug)) {
        try { await liveFiber.dispose() } catch { /* ignore */ }
        return
      }
    } catch (error) {
      try { await liveFiber.dispose() } catch { /* ignore */ }
      throw error
    }

    this.liveFibers.set(rev.slug, {
      revisionId: rev.revision_id,
      slug: rev.slug,
      version: rev.version,
      kind: rev.kind,
      entryFile: rev.entry_file,
      artifactDir,
      artifactDigest: rev.artifact_digest,
      config,
      fiber: liveFiber,
    })
    this.trackMountedPluginTools(rev.slug, rev.version, beforeTools)

    const provenance: RayCapabilityProvenance = pluginRow.provenance_json
      ? JSON.parse(pluginRow.provenance_json) as RayCapabilityProvenance
      : { origin: 'self', verificationDigest: rev.verification_digest! }
    this.raySelf.registerCapability(`plugin:${rev.slug}`, {
      kind: 'plugin',
      version: rev.version,
      active: true,
      provenance,
    })
  }

  private mountVerifiedRevisionSync(
    pluginRow: PluginRow,
    rev: RevisionRow,
    tag: string,
    verifiedPermissions?: RayHotplugDeclaredPermissions,
  ): void {
    if (this.closed || this.liveFibers.has(pluginRow.slug)) return
    let declaredPermissions = verifiedPermissions
    let artifactDir = this.localArtifactDirFor(rev)
    if (declaredPermissions === undefined) {
      const adm = this.verifyAdmissionForLiveMountSync(pluginRow, rev)
      if (!adm.ok) {
        this.quarantinePersistedPlugin(pluginRow, rev, adm.reason)
        throw new Error(adm.reason)
      }
      declaredPermissions = adm.declaredPermissions
      artifactDir = adm.artifactDir
    }
    const entryPath = resolveArtifactEntryPath(artifactDir, rev.entry_file)
    const syncRes = loadPluginModuleSync(entryPath, artifactDir)
    if (!syncRes.ok) {
      void this.mountVerifiedRevisionAsync(pluginRow, rev, tag, declaredPermissions).catch((err) => {
        const msg = err instanceof Error ? err.message : String(err)
        try { this.markColdMountFailed(pluginRow, rev, `clone-async-mount-failed: ${msg}`) } catch { /* ignore */ }
      })
      return
    }
    const mod = syncRes.mod
    const pluginExport = mod.default ?? mod
    assertCordisPluginContract(pluginExport, rev.entry_file, mod)

    const config = JSON.parse(rev.config_json) as Record<string, unknown>
    const effectiveCfg = effectivePluginConfig(pluginExport, config)
    const expObj = pluginExport as {
      name?: unknown
      inject?: unknown
      Config?: unknown
      apply?: (ctx: Context, cfg: unknown) => unknown
    }
    const provenanceForSync: RayCapabilityProvenance = pluginRow.provenance_json
      ? JSON.parse(pluginRow.provenance_json) as RayCapabilityProvenance
      : { origin: 'self', verificationDigest: rev.verification_digest! }
    const catalogMeta: ScopedHotplugMountMeta = {
      slug: rev.slug,
      version: rev.version,
      origin: (provenanceForSync.origin === 'taught' ? 'taught' : 'self') as 'self' | 'taught',
      permissions: declaredPermissions,
      pluginStateRoot: this.pluginStateRoot,
      selfProvidedServices: new Map<string, Set<symbol | undefined>>(),
    }
    const invokeSyncBody = (fiberCtx: Context, resolvedCfg: unknown): unknown => {
      const wrappedCtx = wrapHotplugCatalogContext(fiberCtx, catalogMeta)
      if (typeof pluginExport === 'function') {
        const protoDesc = Object.getOwnPropertyDescriptor(pluginExport, 'prototype')
        if (protoDesc !== undefined && protoDesc.writable === false) {
          const instance = new (pluginExport as new (ctx: Context, cfg: unknown) => Record<symbol, unknown>)(wrappedCtx, resolvedCfg)
          assertMutableTrackerAndShadow(instance, rev.slug)
          const initHooks = instance?.[symbols.initHooks]
          if (Array.isArray(initHooks)) {
            for (const hook of initHooks as Array<() => void>) hook()
          }
          const initFn = instance?.[symbols.init]
          return typeof initFn === 'function' ? (initFn as () => unknown).call(instance) : undefined
        }
        return (pluginExport as (ctx: Context, cfg: unknown) => unknown)(wrappedCtx, resolvedCfg)
      }
      return expObj.apply!(wrappedCtx, resolvedCfg)
    }

    let preMountedDone = false
    let preMountedEffect: unknown
    const validatedSyncInject = expObj.inject !== undefined
      ? validateAndFilterHotplugInjectDeps(expObj.inject, catalogMeta)
      : undefined
    const syncWrapper = {
      ...(typeof expObj.name === 'string' && expObj.name !== 'apply' ? { name: expObj.name } : {}),
      ...(validatedSyncInject !== undefined ? { inject: validatedSyncInject } : {}),
      ...(expObj.Config !== undefined ? { Config: expObj.Config } : {}),
      apply(fiberCtx: Context, resolvedCfg: unknown) {
        if (preMountedDone) {
          preMountedDone = false
          const effect = preMountedEffect
          preMountedEffect = undefined
          return effect
        }
        return invokeSyncBody(fiberCtx, resolvedCfg)
      },
    }

    const beforeTools = this.snapshotVisibleToolNames()
    const liveFiber = this.hostCtx.plugin(syncWrapper as never, effectiveCfg as never) as unknown as {
      state: number
      ctx?: Context & { fiber?: unknown }
      config?: unknown
      _effectiveConfig?: unknown
      _runner?: { epoch?: string }
      resolveConfig?: (cfg: unknown) => unknown
      _updateState?: (cb: () => number | undefined) => void
      dispose: () => Promise<void>
      inertia?: Promise<void>
    }
    const targetFiber = (liveFiber.ctx?.fiber ?? liveFiber) as unknown as {
      state: number
      ctx?: Context
      config?: unknown
      _effectiveConfig?: unknown
      _runner?: { epoch?: string }
      resolveConfig?: (cfg: unknown) => unknown
      _updateState?: (cb: () => number | undefined) => void
      dispose: () => Promise<void>
      inertia?: Promise<void>
    }
    if (targetFiber.state === FIBER_FAILED) {
      try { void liveFiber.dispose() } catch { /* ignore */ }
      throw new Error(`同步挂载插件 ${rev.slug}@${rev.version} 失败（Fiber state=FAILED）`)
    }
    if (
      targetFiber.ctx !== undefined
      && targetFiber.state === FIBER_LOADING
      && targetFiber._runner?.epoch !== CORDIS_INACTIVE_EPOCH
    ) {
      try {
        const resolvedCfg = typeof targetFiber.resolveConfig === 'function'
          ? targetFiber.resolveConfig(targetFiber.config)
          : effectiveCfg
        targetFiber._effectiveConfig = resolvedCfg
        const bodyRes = invokeSyncBody(targetFiber.ctx, resolvedCfg)
        const isThenable = bodyRes !== null
          && (typeof bodyRes === 'object' || typeof bodyRes === 'function')
          && 'then' in (bodyRes as object)
        const isAsyncIter = bodyRes !== null
          && (typeof bodyRes === 'object' || typeof bodyRes === 'function')
          && Symbol.asyncIterator in (bodyRes as object)
        if (typeof bodyRes === 'function') {
          targetFiber.ctx.effect(() => bodyRes as () => unknown)
          preMountedEffect = undefined
        } else {
          preMountedEffect = bodyRes
        }
        preMountedDone = true
        targetFiber.ctx.effect(() => () => {
          preMountedDone = false
          preMountedEffect = undefined
        }, 'ray-hotplug.sync-reset')
        if (!isThenable && !isAsyncIter) {
          if (typeof targetFiber._updateState === 'function') {
            targetFiber._updateState(() => FIBER_ACTIVE)
          } else {
            targetFiber.state = FIBER_ACTIVE
          }
        }
      } catch (error) {
        try { void liveFiber.dispose() } catch { /* ignore */ }
        throw error
      }
    }
    if (liveFiber.inertia !== undefined) {
      void liveFiber.inertia.catch((err) => {
        const msg = err instanceof Error ? err.message : String(err)
        if (this.liveFibers.get(rev.slug)?.fiber === liveFiber) {
          this.liveFibers.delete(rev.slug)
        }
        try { void liveFiber.dispose() } catch { /* ignore */ }
        try { this.markColdMountFailed(pluginRow, rev, `clone-inertia-failed: ${msg}`) } catch { /* ignore */ }
      })
    }

    this.liveFibers.set(rev.slug, {
      revisionId: rev.revision_id,
      slug: rev.slug,
      version: rev.version,
      kind: rev.kind,
      entryFile: rev.entry_file,
      artifactDir,
      artifactDigest: rev.artifact_digest,
      config,
      fiber: liveFiber,
    })
    this.trackMountedPluginTools(rev.slug, rev.version, beforeTools)

    const provenance: RayCapabilityProvenance = pluginRow.provenance_json
      ? JSON.parse(pluginRow.provenance_json) as RayCapabilityProvenance
      : { origin: 'self', verificationDigest: rev.verification_digest! }
    this.raySelf.registerCapability(`plugin:${rev.slug}`, {
      kind: 'plugin',
      version: rev.version,
      active: true,
      provenance,
    })
  }

  private scheduleDeferredColdMount(pluginRow: PluginRow, rev: RevisionRow, requiredServices: string[]): void {
    this.disposeDeferredMount(pluginRow.slug)
    const deferFiber = this.hostCtx.inject(requiredServices as never, async () => {
      if (this.closed || this.liveFibers.has(pluginRow.slug)) return
      try {
        const db = this.assertOpen()
        const freshPlugin = db.prepare(`
          SELECT * FROM ray_hotplug_plugins WHERE slug = ? AND status IN ('active', 'observing')
        `).get(pluginRow.slug) as unknown as PluginRow | undefined
        if (freshPlugin === undefined || freshPlugin.active_artifact_digest !== rev.artifact_digest) {
          return
        }
        const adm = await this.verifyAdmissionForLiveMount(freshPlugin, rev)
        if (!adm.ok) {
          this.quarantinePersistedPlugin(freshPlugin, rev, adm.reason)
          return
        }
        await this.mountVerifiedRevisionAsync(freshPlugin, rev, 'cold-deferred', adm.declaredPermissions)
      } catch (error) {
        const errMsg = error instanceof Error ? error.message : String(error)
        try { this.markColdMountFailed(pluginRow, rev, `cold-deferred-mount-failed: ${errMsg}`) } catch { /* ignore */ }
      } finally {
        const currentDefer = this.deferredMountFibers.get(pluginRow.slug)
        if (currentDefer === deferFiber) {
          this.deferredMountFibers.delete(pluginRow.slug)
          queueMicrotask(() => {
            void Promise.resolve(deferFiber.dispose()).catch(() => {})
          })
        }
      }
    }) as unknown as { dispose: () => Promise<unknown> | void }
    this.deferredMountFibers.set(pluginRow.slug, deferFiber)
  }

  async mountPersistedPlugins(): Promise<void> {
    if (this.closed || this.db === undefined) return
    const db = this.assertOpen()
    this.normalizeRevisionPaths()
    const pluginRows = db.prepare(`
      SELECT * FROM ray_hotplug_plugins WHERE status IN ('active', 'observing') ORDER BY updated_at ASC, slug ASC
    `).all() as unknown as PluginRow[]

    for (const pluginRow of pluginRows) {
      if (this.closed) return
      if (this.liveFibers.has(pluginRow.slug)) continue
      if (isProtectedSpineOrKernelId(pluginRow.slug) || !pluginRow.active_version || !pluginRow.active_artifact_digest) {
        continue
      }
      const rev = db.prepare(`
        SELECT * FROM ray_hotplug_revisions
        WHERE slug = ? AND version = ? AND artifact_digest = ? AND status IN ('active', 'observing')
        ORDER BY created_at DESC, rowid DESC LIMIT 1
      `).get(pluginRow.slug, pluginRow.active_version, pluginRow.active_artifact_digest) as unknown as RevisionRow | undefined
      if (rev === undefined) continue

      const adm = await this.verifyAdmissionForLiveMount(pluginRow, rev)
      if (!adm.ok) {
        this.quarantinePersistedPlugin(pluginRow, rev, adm.reason)
        continue
      }

      try {
        const precondition = JSON.parse(rev.precondition_json) as RayHotplugPrecondition
        const requiredServices = (precondition.requiredServices ?? []).map(s => s.trim()).filter(Boolean)
        const allReady = requiredServices.every(svc => this.hostCtx.get(svc as never, true) !== undefined)
        if (allReady) {
          await this.mountVerifiedRevisionAsync(pluginRow, rev, 'cold', adm.declaredPermissions)
        } else {
          this.scheduleDeferredColdMount(pluginRow, rev, requiredServices)
        }
      } catch (error) {
        const errMsg = error instanceof Error ? error.message : String(error)
        this.markColdMountFailed(pluginRow, rev, `cold-restart-integrity-failed: ${errMsg}`)
      }
    }
  }

  private mountPersistedPluginsSync(): void {
    if (this.closed || this.db === undefined) return
    const db = this.assertOpen()
    const pluginRows = db.prepare(`
      SELECT * FROM ray_hotplug_plugins WHERE status IN ('active', 'observing') ORDER BY updated_at ASC, slug ASC
    `).all() as unknown as PluginRow[]

    for (const pluginRow of pluginRows) {
      if (this.closed) return
      if (this.liveFibers.has(pluginRow.slug)) continue
      if (isProtectedSpineOrKernelId(pluginRow.slug) || !pluginRow.active_version || !pluginRow.active_artifact_digest) {
        continue
      }
      const rev = db.prepare(`
        SELECT * FROM ray_hotplug_revisions
        WHERE slug = ? AND version = ? AND artifact_digest = ? AND status IN ('active', 'observing')
        ORDER BY created_at DESC, rowid DESC LIMIT 1
      `).get(pluginRow.slug, pluginRow.active_version, pluginRow.active_artifact_digest) as unknown as RevisionRow | undefined
      if (rev === undefined) continue

      const adm = this.verifyAdmissionForLiveMountSync(pluginRow, rev)
      if (!adm.ok) {
        this.quarantinePersistedPlugin(pluginRow, rev, adm.reason)
        continue
      }

      try {
        const precondition = JSON.parse(rev.precondition_json) as RayHotplugPrecondition
        const requiredServices = (precondition.requiredServices ?? []).map(s => s.trim()).filter(Boolean)
        const allReady = requiredServices.every(svc => this.hostCtx.get(svc as never, true) !== undefined)
        if (allReady) {
          this.mountVerifiedRevisionSync(pluginRow, rev, 'clone', adm.declaredPermissions)
        } else {
          this.scheduleDeferredColdMount(pluginRow, rev, requiredServices)
        }
      } catch (error) {
        const errMsg = error instanceof Error ? error.message : String(error)
        this.markColdMountFailed(pluginRow, rev, `clone-reload-failed: ${errMsg}`)
      }
    }
  }

  listPlugins(): RayHotplugPluginSummary[] {
    const db = this.assertOpen()
    const rows = db.prepare(`
      SELECT * FROM ray_hotplug_plugins ORDER BY updated_at DESC, slug ASC
    `).all() as unknown as PluginRow[]
    return rows.map(row => ({
      slug: row.slug,
      kind: row.kind,
      ...(row.active_version === null ? {} : { activeVersion: row.active_version }),
      ...(row.active_artifact_digest === null ? {} : { activeArtifactDigest: row.active_artifact_digest }),
      ...(row.previous_version === null ? {} : { previousVersion: row.previous_version }),
      ...(row.previous_artifact_digest === null ? {} : { previousArtifactDigest: row.previous_artifact_digest }),
      status: row.status,
      ...(row.quarantine_reason === null || row.quarantine_reason === undefined ? {} : { quarantineReason: row.quarantine_reason }),
      ...(row.provenance_json === null ? {} : { provenance: JSON.parse(row.provenance_json) as RayCapabilityProvenance }),
      precondition: JSON.parse(row.precondition_json) as RayHotplugPrecondition,
      liveMounted: this.liveFibers.has(row.slug),
      updatedAt: row.updated_at,
    }))
  }

  getRevisions(slug: string): RayHotplugRevisionRecord[] {
    const db = this.assertOpen()
    const rows = db.prepare(`
      SELECT * FROM ray_hotplug_revisions WHERE slug = ? ORDER BY created_at DESC, rowid DESC
    `).all(slug) as unknown as RevisionRow[]
    return rows.map(rowToRevision)
  }

  private preparePluginArtifact(
    input: RayHotplugStageInput,
    options: Readonly<{ sourceDirForDeps?: string }> = {},
  ):
    | {
        ok: true
        slug: string
        version: string
        sourceEntryFile: string
        normalizedFiles: RayHotplugPluginFile[]
        precondition: RayHotplugPrecondition
        declaredPermissions: RayHotplugDeclaredPermissions
        permissionsDigest: string
        astGateDigest: string
        config: Record<string, unknown>
        compiledEntryFile: string
        allArtifactFiles: Map<string, string>
        resolvedDeps: Map<string, ResolvedPluginDep>
        artifactDigest: string
        sourceDigest: string
      }
    | { ok: false; reason: string } {
    const slug = input.slug.trim()
    const version = input.version.trim()
    if (!SLUG_RE.test(slug)) {
      return { ok: false, reason: `非法插件标识：${input.slug}` }
    }
    if (!SEMVER_OR_REV_RE.test(version)) {
      return { ok: false, reason: `非法插件版本号：${input.version}` }
    }
    if (input.files.length === 0) {
      return { ok: false, reason: '插件源码文件列表不能为空' }
    }

    const normalizedFiles = input.files.map(file => ({
      path: normalizeRelativeFilePath(file.path),
      content: file.content,
    }))
    const sourceEntryFile = normalizeRelativeFilePath(resolveStageEntryFile(normalizedFiles, input.entryFile))
    if (!normalizedFiles.some(f => f.path === sourceEntryFile)) {
      return { ok: false, reason: `缺少入口文件：${sourceEntryFile}` }
    }

    const safetyError = inspectPluginSourceSafety(slug, this.raySelf.rayHome, normalizedFiles)
    if (safetyError !== undefined) {
      return { ok: false, reason: safetyError }
    }

    const precondition: RayHotplugPrecondition = {
      ...(Array.isArray(input.precondition?.requiredServices)
        ? { requiredServices: input.precondition!.requiredServices.map(s => s.trim()).filter(Boolean) }
        : {}),
      ...(typeof input.precondition?.iffNote === 'string' && input.precondition.iffNote.trim() !== ''
        ? { iffNote: input.precondition.iffNote.trim() }
        : {}),
    }
    const config = input.config ? { ...input.config } : {}

    const sourceDir = options.sourceDirForDeps ?? this.localSourceDirFor(slug)
    let pkgJsonObj: Record<string, unknown> = {}
    const pkgFile = normalizedFiles.find(f => f.path === 'package.json')
    if (pkgFile !== undefined) {
      try {
        const parsed = JSON.parse(pkgFile.content) as unknown
        if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
          return { ok: false, reason: 'package.json 必须为 JSON 对象' }
        }
        pkgJsonObj = parsed as Record<string, unknown>
      } catch (error) {
        return {
          ok: false,
          reason: `package.json 解析失败：${error instanceof Error ? error.message : String(error)}`,
        }
      }
    }

    const rawPkgPerms = pkgJsonObj.rayPermissions !== null && typeof pkgJsonObj.rayPermissions === 'object' && !Array.isArray(pkgJsonObj.rayPermissions)
      ? pkgJsonObj.rayPermissions as Partial<RayHotplugDeclaredPermissions>
      : undefined
    const rawPerms: Partial<RayHotplugDeclaredPermissions> | undefined = input.permissions ?? rawPkgPerms

    let declaredPermissions: RayHotplugDeclaredPermissions
    try {
      const hasExplicitHostApis = Array.isArray(rawPerms?.hostApis)
      const hostApis = hasExplicitHostApis
        ? rawPerms!.hostApis!
        : (input.kind === 'tool' ? (['tools'] as RayHotplugHostApi[]) : ([] as RayHotplugHostApi[]))
      const requiredServices = Array.isArray(rawPerms?.requiredServices)
        ? rawPerms!.requiredServices!
        : (precondition.requiredServices ?? [])
      const storage = rawPerms?.storage !== undefined
        ? rawPerms.storage
        : (hostApis.includes('rayPluginState') ? 'scoped-ray-home' : 'none')
      declaredPermissions = normalizeDeclaredPermissions({
        requiredServices,
        hostApis,
        storage,
      })
    } catch (error) {
      return {
        ok: false,
        reason: `插件权限声明无效：${error instanceof Error ? error.message : String(error)}`,
      }
    }

    const declaredServiceSet = new Set(declaredPermissions.requiredServices)
    for (const reqSvc of precondition.requiredServices ?? []) {
      if (!declaredServiceSet.has(reqSvc)) {
        return {
          ok: false,
          reason: `precondition requiredService '${reqSvc}' 未包含在 declaredPermissions.requiredServices`,
        }
      }
    }
    const permissionsDigest = computeDeclaredPermissionsDigest(declaredPermissions)

    let compiledEntryFile: string
    let allArtifactFiles: Map<string, string>
    let resolvedDeps: ReturnType<typeof resolvePluginDependencies>
    let astGateDigest: string
    try {
      resolvedDeps = resolvePluginDependencies(pkgJsonObj, this.raySelf.rayHome, { sourceDir })
      const compiled = compilePluginFiles({
        slug,
        version,
        entryFile: sourceEntryFile,
        files: normalizedFiles,
        resolvedDeps,
        declaredPermissions,
        skipAstGateForSandboxTestOnly: input._unsafeSkipAstGateForSandboxTestOnly === true,
      })
      compiledEntryFile = compiled.compiledEntryFile
      allArtifactFiles = new Map(compiled.compiledFiles)
      astGateDigest = compiled.astGateDigest
    } catch (error) {
      return {
        ok: false,
        reason: error instanceof Error ? error.message : String(error),
      }
    }
    allArtifactFiles.set('.precondition.json', `${JSON.stringify(precondition)}\n`)
    allArtifactFiles.set('.permissions.json', `${JSON.stringify(declaredPermissions)}\n`)

    const sourceEntries = normalizedFiles
      .map(f => ({ path: f.path, sha256: sha256Text(f.content) }))
      .sort((a, b) => a.path.localeCompare(b.path))
    const sourceDigest = sha256Text(canonicalJson(sourceEntries))

    const artifactEntries = [...allArtifactFiles.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([path, content]) => ({ path, sha256: sha256Text(content) }))
    const artifactDigest = sha256Text(canonicalJson(artifactEntries))

    return {
      ok: true,
      slug,
      version,
      sourceEntryFile,
      normalizedFiles,
      precondition,
      declaredPermissions,
      permissionsDigest,
      astGateDigest,
      config,
      compiledEntryFile,
      allArtifactFiles,
      resolvedDeps,
      artifactDigest,
      sourceDigest,
    }
  }

  private static readonly STAGE1_RUNNER_SCRIPT = `
import { spawnSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import {
  chmodSync,
  closeSync,
  constants as fsConstants,
  existsSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path'
import { pathToFileURL } from 'node:url'

const writeStdout = process.stdout.write.bind(process.stdout)
const chunks = []
for await (const chunk of process.stdin) chunks.push(chunk)
const payload = JSON.parse(Buffer.concat(chunks).toString('utf8'))
const {
  compiledEntryPath,
  entryFile,
  artifactDir,
  slug,
  version,
  config,
  trialTag,
  stubServices,
  declaredPermissions,
  trialStateRoot,
  trialCwd,
  resolvePaths,
  protectedCanonicalIds,
  protectedHostServiceIds,
  markerNonce,
  ipcInDir,
  ipcOutDir,
} = payload

const hasIpc = typeof ipcInDir === 'string' && ipcInDir.length > 0 && typeof ipcOutDir === 'string' && ipcOutDir.length > 0

const atomicWriteJson = (filePath, value) => {
  const tmpPath = filePath + '.tmp.' + process.pid
  writeFileSync(tmpPath, JSON.stringify(value), { encoding: 'utf8', mode: 0o600 })
  renameSync(tmpPath, filePath)
}

let cleanExit = false
process.on('exit', (code) => {
  if (!cleanExit && hasIpc) {
    try { atomicWriteJson(join(ipcOutDir, 'exited.json'), { ok: false, code }) } catch {}
  }
})

const canonicalId = raw => String(raw ?? '').trim().toLowerCase().replaceAll(/[^a-z0-9]/g, '')
const protectedSet = new Set([...(protectedCanonicalIds ?? []), ...(protectedHostServiceIds ?? [])])
const isProtected = raw => {
  const c = canonicalId(raw)
  if (!c) return false
  const slash = String(raw).startsWith('@') ? String(raw).indexOf('/') : -1
  const unscopedC = slash > 0 ? canonicalId(String(raw).slice(slash + 1)) : c
  return protectedSet.has(c) || protectedSet.has(unscopedC) || c.includes('bodykernel') || unscopedC.includes('bodykernel')
}

const require = createRequire(import.meta.url)
let cordisMod
try {
  cordisMod = await import('@deepseek-ai/cordis')
} catch {
  const resolved = require.resolve('@deepseek-ai/cordis', { paths: resolvePaths ?? [] })
  cordisMod = await import(pathToFileURL(resolved).href)
}
const { Context, symbols } = cordisMod

const allowedApis = new Set(Array.isArray(declaredPermissions?.hostApis) ? declaredPermissions.hostApis : [])
const allowedServices = new Set(Array.isArray(declaredPermissions?.requiredServices) ? declaredPermissions.requiredServices : [])
const trialHostApiNames = new Set(['tools', 'rayPluginState', 'subprocess', 'shell'])
const selfProvidedTrialServices = new Set()

const ensurePathInRoot = (rootDir, target) => {
  const absRoot = resolve(rootDir)
  const absTarget = resolve(target)
  if (absTarget === absRoot) return true
  const rel = relative(absRoot, absTarget)
  return rel !== '' && rel !== '..' && !rel.startsWith('..' + sep) && !isAbsolute(rel)
}

const canonTrialCwd = realpathSync(typeof trialCwd === 'string' && trialCwd !== '' ? trialCwd : process.cwd())
const resolveCwdInsideTrial = (rawCwd) => {
  const candidate = resolve(canonTrialCwd, typeof rawCwd === 'string' && rawCwd.trim() !== '' ? rawCwd : canonTrialCwd)
  let probe = candidate
  while (!existsSync(probe)) {
    const parent = dirname(probe)
    if (parent === probe) break
    probe = parent
  }
  const realProbe = realpathSync(probe)
  if (!ensurePathInRoot(canonTrialCwd, realProbe) || !ensurePathInRoot(canonTrialCwd, candidate)) {
    throw new Error('Stage 1 working directory escapes trialCwd')
  }
  return candidate
}

const makeOutputReader = (fullText) => ({
  readFrom(fromByte = 0) {
    const buf = Buffer.from(fullText, 'utf8')
    const offset = Math.max(0, Number(fromByte) || 0)
    const slice = buf.subarray(offset)
    return {
      text: slice.toString('utf8'),
      nextOffset: buf.length,
      lossy: false,
    }
  },
})

const createTrialPluginState = (rootDir) => {
  const MAX_ENTRY_BYTES = 4 * 1024 * 1024
  const MAX_TOTAL_BYTES = 32 * 1024 * 1024
  mkdirSync(rootDir, { recursive: true, mode: 0o700 })
  chmodSync(rootDir, 0o700)
  const canonRoot = realpathSync(rootDir)
  const validateKey = (key) => {
    if (
      typeof key !== 'string'
      || key === ''
      || key.includes('\\0')
      || key.includes('\\r')
      || key.includes('\\n')
      || key.includes('\\\\')
      || key.startsWith('/')
      || key.endsWith('/')
      || key.split('/').some(seg => seg === '' || seg === '.' || seg === '..')
      || !/^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/u.test(key)
    ) {
      throw new Error('RAY_PLUGIN_STATE_INVALID_KEY')
    }
    const target = resolve(canonRoot, key)
    if (target === canonRoot || !ensurePathInRoot(canonRoot, target)) {
      throw new Error('RAY_PLUGIN_STATE_PATH_ESCAPE')
    }
    const rel = relative(canonRoot, target).replaceAll('\\\\', '/')
    let cursor = canonRoot
    const parts = rel.split('/').filter(Boolean)
    for (let i = 0; i < parts.length; i += 1) {
      cursor = join(cursor, parts[i])
      if (!existsSync(cursor)) break
      const st = lstatSync(cursor)
      if (st.isSymbolicLink()) throw new Error('RAY_PLUGIN_STATE_UNSAFE_FILE')
      if (i < parts.length - 1 && !st.isDirectory()) throw new Error('RAY_PLUGIN_STATE_UNSAFE_FILE')
    }
    return target
  }
  const measureBytes = (excludePath) => {
    let total = 0
    const walk = (dir) => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        if (entry.name.startsWith('.tmp.') || entry.isSymbolicLink()) continue
        const full = join(dir, entry.name)
        if (entry.isDirectory()) walk(full)
        else if (entry.isFile() && full !== excludePath) total += lstatSync(full).size
      }
    }
    walk(canonRoot)
    return total
  }
  const stateApi = {
    slug,
    getText(key) {
      const p = validateKey(key)
      if (!existsSync(p)) return undefined
      const st = lstatSync(p)
      if (st.isSymbolicLink() || !st.isFile()) throw new Error('RAY_PLUGIN_STATE_UNSAFE_FILE')
      const fd = openSync(p, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW)
      try {
        const fst = fstatSync(fd)
        if (!fst.isFile() || fst.size > MAX_ENTRY_BYTES) throw new Error('RAY_PLUGIN_STATE_UNSAFE_FILE')
        return readFileSync(fd, 'utf8')
      } finally { closeSync(fd) }
    },
    setText(key, text) {
      if (typeof text !== 'string') throw new Error('RAY_PLUGIN_STATE_INVALID_VALUE')
      const bytes = Buffer.byteLength(text, 'utf8')
      if (bytes > MAX_ENTRY_BYTES) throw new Error('RAY_PLUGIN_STATE_ENTRY_LIMIT')
      const p = validateKey(key)
      if (measureBytes(p) + bytes > MAX_TOTAL_BYTES) throw new Error('RAY_PLUGIN_STATE_QUOTA_EXCEEDED')
      const parentDir = dirname(p)
      const relParent = relative(canonRoot, parentDir).replaceAll('\\\\', '/')
      if (relParent !== '') {
        let cur = canonRoot
        for (const seg of relParent.split('/')) {
          cur = join(cur, seg)
          if (existsSync(cur)) {
            const st = lstatSync(cur)
            if (st.isSymbolicLink() || !st.isDirectory()) throw new Error('RAY_PLUGIN_STATE_UNSAFE_FILE')
          } else {
            mkdirSync(cur, { recursive: true, mode: 0o700 })
            chmodSync(cur, 0o700)
          }
        }
      }
      if (existsSync(p)) {
        const st = lstatSync(p)
        if (st.isSymbolicLink() || !st.isFile()) throw new Error('RAY_PLUGIN_STATE_UNSAFE_FILE')
      }
      const tmp = join(parentDir, '.tmp.' + process.pid + '.' + randomUUID())
      const fd = openSync(tmp, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_NOFOLLOW, 0o600)
      try { writeFileSync(fd, text, 'utf8') } finally { closeSync(fd) }
      chmodSync(tmp, 0o600)
      renameSync(tmp, p)
    },
    getJson(key) {
      const t = stateApi.getText(key)
      return t === undefined ? undefined : JSON.parse(t)
    },
    setJson(key, value) {
      const serialized = JSON.stringify(value)
      if (typeof serialized !== 'string') throw new Error('RAY_PLUGIN_STATE_INVALID_VALUE')
      stateApi.setText(key, serialized)
    },
    delete(key) {
      const p = validateKey(key)
      if (!existsSync(p)) return false
      if (lstatSync(p).isSymbolicLink()) throw new Error('RAY_PLUGIN_STATE_UNSAFE_FILE')
      unlinkSync(p)
      return true
    },
    list(prefix = '') {
      if (!existsSync(canonRoot)) return Object.freeze([])
      const out = []
      const walk = (dir) => {
        for (const entry of readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
          if (entry.name.startsWith('.tmp.') || entry.isSymbolicLink()) continue
          const full = join(dir, entry.name)
          if (entry.isDirectory()) walk(full)
          else if (entry.isFile()) {
            const rel = relative(canonRoot, full).replaceAll('\\\\', '/')
            if (!prefix || rel.startsWith(prefix)) out.push(rel)
          }
        }
      }
      walk(canonRoot)
      return Object.freeze(out.sort((a, b) => a.localeCompare(b)))
    },
  }
  return Object.freeze(stateApi)
}

const trialCtx = new Context()
trialCtx.baseUrl = pathToFileURL(artifactDir + '/').href
const registeredTrialTools = []
const toolsStub = {
  register: (def) => {
    const toolName = typeof def?.name === 'string' ? def.name : 'unknown'
    registeredTrialTools.push(toolName)
    return () => {
      const idx = registeredTrialTools.indexOf(toolName)
      if (idx >= 0) registeredTrialTools.splice(idx, 1)
    }
  },
}
if (allowedApis.has('tools')) {
  trialCtx.provide('tools', toolsStub)
}
let trialScopedState
if (allowedApis.has('rayPluginState') && declaredPermissions?.storage === 'scoped-ray-home' && typeof trialStateRoot === 'string') {
  trialScopedState = createTrialPluginState(trialStateRoot)
  trialCtx.provide('rayPluginState', trialScopedState)
}
const trialSubprocess = allowedApis.has('subprocess')
  ? Object.freeze({
      spawn(spec) {
        const cwd = resolveCwdInsideTrial(spec?.cwd)
        const argv = Array.isArray(spec?.argv) ? spec.argv.map(String) : []
        if (argv.length === 0) throw new Error('Stage 1 subprocess argv must not be empty')
        const stdinInput = typeof spec?.stdio?.stdin === 'object' && spec.stdio.stdin !== null && typeof spec.stdio.stdin.data === 'string'
          ? spec.stdio.stdin.data
          : undefined
        const res = spawnSync(argv[0], argv.slice(1), {
          cwd,
          env: {},
          encoding: 'utf8',
          timeout: Math.min(Number(spec?.graceMs ?? 5000) || 5000, 5000),
          maxBuffer: 1024 * 1024,
          ...(stdinInput !== undefined ? { input: stdinInput } : {}),
        })
        const stdoutText = res.stdout ?? ''
        const stderrText = res.stderr ?? (res.error ? String(res.error.message || res.error) : '')
        return {
          pid: res.pid ?? 0,
          stdin: undefined,
          stdout: undefined,
          stderr: undefined,
          control: undefined,
          collected: {
            stdout: makeOutputReader(stdoutText),
            stderr: makeOutputReader(stderrText),
          },
          done: Promise.resolve({
            exitCode: res.error ? null : (res.status ?? null),
            signal: res.signal ?? null,
          }),
          terminate() {},
          kill() {},
          async waitForExit() { return true },
        }
      },
      async spawnTerminal(spec) {
        return this.spawn(spec)
      },
      async resolveExecutable(command) {
        return { executable: String(command ?? '') }
      },
      async terminalEnvironment() {
        return { platform: process.platform === 'win32' ? 'windows' : 'posix' }
      },
    })
  : undefined
if (trialSubprocess !== undefined) {
  trialCtx.provide('subprocess', trialSubprocess)
}
const trialShell = allowedApis.has('shell')
  ? Object.freeze({
      resolve(request) {
        const workdir = resolveCwdInsideTrial(request?.workdir)
        const timeoutMs = Math.min(Number(request?.timeoutMs ?? 5000) || 5000, 5000)
        return {
          command: String(request?.command ?? ''),
          workdir,
          timeoutMs,
          onExpiry: request?.onExpiry === 'none' ? 'none' : 'kill',
          stdoutMaxBytes: typeof request?.stdoutMaxBytes === 'number' ? request.stdoutMaxBytes : 1024 * 1024,
          sandboxPolicy: request?.sandboxPolicy,
        }
      },
      async execute(spec) {
        const workdir = resolveCwdInsideTrial(spec?.workdir)
        const timeoutMs = Math.min(Number(spec?.timeoutMs ?? 5000) || 5000, 5000)
        const res = spawnSync('/bin/sh', ['-c', String(spec?.command ?? '')], {
          cwd: workdir,
          env: {},
          encoding: 'utf8',
          timeout: timeoutMs,
          maxBuffer: 1024 * 1024,
          ...(typeof spec?.stdin === 'string' ? { input: spec.stdin } : {}),
        })
        const timedOut = res.error?.code === 'ETIMEDOUT'
        const exitCode = res.error ? null : (res.status ?? null)
        const signal = res.signal ?? null
        const stdoutText = res.stdout ?? ''
        const stderrText = res.stderr ?? (res.error ? String(res.error.message || res.error) : '')
        let readDone = false
        return {
          status: 'completed',
          exitCode,
          signal,
          done: Promise.resolve(),
          async result() {
            return {
              exitCode,
              signal,
              timedOut,
              aborted: false,
              timeoutMs,
              stdout: { text: stdoutText, truncated: false },
              stderr: { text: stderrText, truncated: false },
            }
          },
          readOutput() {
            if (readDone) return { delta: '', lossy: false }
            readDone = true
            const delta = stdoutText + (stderrText ? '\\n' + stderrText : '')
            return { delta, lossy: false }
          },
          observed: {
            stdout: makeOutputReader(stdoutText),
            stderr: makeOutputReader(stderrText),
          },
          kill() { return false },
        }
      },
    })
  : undefined
if (trialShell !== undefined) {
  trialCtx.provide('shell', trialShell)
}

for (const [svcName, svcInfo] of Object.entries(stubServices ?? {})) {
  const stub = { ...(svcInfo?.plain ?? {}) }
  for (const methodName of svcInfo?.methods ?? []) {
    stub[methodName] = () => undefined
  }
  trialCtx.provide(svcName, stub)
}

const isTrialServicePermitted = (svcName) => {
  if (isProtected(svcName)) return false
  if (svcName === 'logger') return true
  if (selfProvidedTrialServices.has(svcName)) return true
  if (trialHostApiNames.has(svcName)) {
    if (svcName === 'rayPluginState') {
      return allowedApis.has('rayPluginState') && declaredPermissions?.storage === 'scoped-ray-home'
    }
    return allowedApis.has(svcName)
  }
  return allowedServices.has(svcName)
}

const reflectProto = Object.getPrototypeOf(trialCtx.reflect)
const registryProto = Object.getPrototypeOf(trialCtx.registry)
const origTrialGet = (name, required) => reflectProto.get.call(trialCtx.reflect, name, required)
trialCtx.get = function (name, required) {
  if (!isTrialServicePermitted(name)) {
    throw new Error('RAY_HOTPLUG_PERMISSION_DENIED: plugin ' + slug + ' is not permitted to access service ' + String(name))
  }
  return reflectProto.get.call(this, name, required)
}
trialCtx.provide = function (name, val, check) {
  if (isProtected(name) || trialHostApiNames.has(name)) {
    throw new Error('RAY_HOTPLUG_DENIED: plugin ' + slug + ' cannot provide protected service ' + String(name))
  }
  const disposer = reflectProto.provide.call(this, name, val, check)
  selfProvidedTrialServices.add(name)
  return disposer
}
trialCtx.inject = function (deps, cb, ...rest) {
  const checkDep = (d) => {
    if (isProtected(d) || !isTrialServicePermitted(d)) {
      throw new Error('RAY_HOTPLUG_PERMISSION_DENIED: plugin ' + slug + ' cannot inject undeclared/protected service ' + String(d))
    }
  }
  if (Array.isArray(deps)) {
    for (const d of deps) if (typeof d === 'string') checkDep(d)
  } else if (deps && typeof deps === 'object') {
    if (Array.isArray(deps.required) || Array.isArray(deps.optional)) {
      for (const d of [...(deps.required ?? []), ...(deps.optional ?? [])]) if (typeof d === 'string') checkDep(d)
    } else {
      for (const k of Object.keys(deps)) checkDep(k)
    }
  }
  return registryProto.inject.call(this, deps, cb, ...rest)
}

const skipServiceProps = new Set([
  'constructor', '__proto__', 'ctx', 'caller', 'registry', 'root', 'fiber', 'reflect', 'events', 'logger',
  'start', 'stop', 'fork', 'toString', 'valueOf', 'hasOwnProperty', 'isPrototypeOf', 'propertyIsEnumerable',
  'toLocaleString', '__defineGetter__', '__defineSetter__', '__lookupGetter__', '__lookupSetter__',
])

const describeServiceObject = (val) => {
  const methods = new Set()
  const plain = {}
  if (!val || (typeof val !== 'object' && typeof val !== 'function')) {
    return { methods: [], plain }
  }
  for (const key of Object.keys(val)) {
    if (skipServiceProps.has(key)) continue
    try {
      const v = val[key]
      if (typeof v === 'function') {
        methods.add(key)
      } else if (v !== undefined) {
        plain[key] = JSON.parse(JSON.stringify(v))
      }
    } catch {}
  }
  let proto = Object.getPrototypeOf(val)
  while (proto && proto !== Object.prototype) {
    for (const key of Object.getOwnPropertyNames(proto)) {
      if (skipServiceProps.has(key)) continue
      try {
        if (typeof val[key] === 'function') {
          methods.add(key)
        }
      } catch {}
    }
    proto = Object.getPrototypeOf(proto)
  }
  return { methods: [...methods], plain }
}

const describeModule = (mod) => {
  const out = {}
  for (const key of Object.keys(mod)) {
    try {
      const val = mod[key]
      if (typeof val === 'function') {
        out[key] = { kind: 'function' }
      } else if (val !== undefined) {
        out[key] = { kind: 'value', value: JSON.parse(JSON.stringify(val)) }
      } else {
        out[key] = { kind: 'undefined' }
      }
    } catch {
      out[key] = { kind: typeof mod[key] }
    }
  }
  return out
}

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))

let trialFiber
let trialFiberDisposed = false
try {
  const moduleUrl = pathToFileURL(compiledEntryPath).href + '?trial=' + encodeURIComponent(trialTag)
  const mod = await import(moduleUrl)
  const pluginExport = mod.default ?? mod
  const valid = typeof pluginExport === 'function'
    || (pluginExport !== null && typeof pluginExport === 'object' && typeof pluginExport.apply === 'function')
  if (!valid) {
    throw new Error('入口 ' + entryFile + ' 未导出有效的 Cordis 插件（函数 / Service 类 / { apply } 对象）')
  }
  for (const candidate of [mod.name, pluginExport?.name]) {
    if (typeof candidate === 'string' && isProtected(candidate)) {
      throw new Error('RAY_HOTPLUG_DENIED: 插件导出 name=' + candidate + ' 属于受保护脊髓/内核范围，拒绝加载')
    }
  }
  const checkForbiddenVerifyOnObject = (obj) => {
    if (obj === null || (typeof obj !== 'object' && typeof obj !== 'function')) return undefined
    for (const key of ['verifyTrial', 'verifyLive']) {
      if (Object.prototype.hasOwnProperty.call(obj, key)) {
        const desc = Object.getOwnPropertyDescriptor(obj, key)
        if (desc && (typeof desc.get === 'function' || typeof desc.value === 'function')) {
          return key
        }
      }
      try {
        if (typeof obj[key] === 'function') return key
      } catch {
        return key
      }
    }
    return undefined
  }
  const findForbiddenVerifyExport = (target) => {
    const direct = checkForbiddenVerifyOnObject(target)
    if (direct !== undefined) return direct
    if (typeof target === 'function') {
      let proto
      try {
        proto = target.prototype
      } catch {
        return 'verifyTrial'
      }
      if (proto !== null && typeof proto === 'object') {
        return checkForbiddenVerifyOnObject(proto)
      }
    }
    return undefined
  }
  const forbiddenVerify = findForbiddenVerifyExport(mod) ?? findForbiddenVerifyExport(mod.default) ?? findForbiddenVerifyExport(pluginExport)
  if (forbiddenVerify !== undefined) {
    throw new Error('RAY_SELF_ATTESTATION_REJECTED: 候选插件不得导出 ' + forbiddenVerify + ' 自证接口；verifyTrial/verifyLive 已废除，必须由独立验收器验证 (independent verification required)')
  }
  if (pluginExport?.inject !== undefined) {
    const validArray = Array.isArray(pluginExport.inject) && pluginExport.inject.every(item => typeof item === 'string' && item.trim() !== '')
    const validRecord = pluginExport.inject !== null && typeof pluginExport.inject === 'object' && !Array.isArray(pluginExport.inject)
    if (!validArray && !validRecord) {
      throw new Error('入口 ' + entryFile + ' 的 Cordis inject 声明格式无效')
    }
  }
  const effConfig = (pluginExport?.Config === undefined && Object.keys(config ?? {}).length === 0) ? undefined : (config ?? {})
  trialFiber = trialCtx.plugin(pluginExport, effConfig)
  if (trialFiber?.inertia !== undefined) await trialFiber.inertia
  await Promise.resolve(trialFiber).catch(() => undefined)
  if (trialFiber?.state === 3) {
    throw new Error('插件 ' + slug + '@' + version + ' 在隔离 Trial 上下文启动失败')
  }

  if (hasIpc) {
    const isolateSym = symbols?.isolate ?? Symbol.for('cordis.isolate')
    const rootSym = symbols?.root ?? Symbol.for('cordis.root')
    const store = (trialCtx[rootSym] ?? trialCtx)?.[isolateSym] ?? {}
    const services = {}
    for (const svcName of Object.keys(store)) {
      if (svcName === 'tools' || svcName === 'rayPluginState' || svcName === 'subprocess' || svcName === 'shell') continue
      const svcVal = trialCtx.get(svcName, false)
      if (svcVal !== undefined) {
        services[svcName] = describeServiceObject(svcVal)
      }
    }
    atomicWriteJson(join(ipcOutDir, 'ready.json'), {
      ok: true,
      registeredTrialTools: [...registeredTrialTools],
      services,
      modInfo: describeModule(mod),
    })

    const shutdownPath = join(ipcInDir, 'shutdown.json')
    const handledReqFiles = new Set()
    const handledSeqs = new Set()
    const rpcDeadline = Date.now() + 28_000
    let receivedShutdown = false
    while (Date.now() < rpcDeadline) {
      if (existsSync(shutdownPath)) {
        let shutPayload
        try { shutPayload = JSON.parse(readFileSync(shutdownPath, 'utf8')) } catch {}
        if (!shutPayload || shutPayload.nonce !== markerNonce) {
          throw new Error('Stage 1 shutdown nonce mismatch')
        }
        receivedShutdown = true
        break
      }
      let entries = []
      try { entries = readdirSync(ipcInDir) } catch {}
      const reqFiles = entries
        .filter(name => /^req-\\d+\\.json$/u.test(name) && !handledReqFiles.has(name))
        .sort((a, b) => Number(a.slice(4, -5)) - Number(b.slice(4, -5)))
      for (const reqFile of reqFiles) {
        const reqPath = join(ipcInDir, reqFile)
        let req
        try {
          req = JSON.parse(readFileSync(reqPath, 'utf8'))
        } catch {
          continue
        }
        handledReqFiles.add(reqFile)
        if (
          !req
          || typeof req.seq !== 'number'
          || typeof req.reqNonce !== 'string'
          || req.reqNonce === ''
          || handledSeqs.has(req.seq)
        ) {
          continue
        }
        handledSeqs.add(req.seq)
        const respPath = join(ipcOutDir, 'resp-' + req.seq + '.json')
        try {
          let raw
          if (req.target === 'service') {
            const svc = origTrialGet(req.serviceName, false)
            if (!svc || typeof svc[req.method] !== 'function') {
              throw new Error('Service method unavailable: ' + String(req.serviceName) + '.' + String(req.method))
            }
            raw = svc[req.method](...(Array.isArray(req.args) ? req.args : []))
          } else {
            if (typeof mod[req.method] !== 'function') {
              throw new Error('Module export is not callable: ' + String(req.method))
            }
            raw = mod[req.method](...(Array.isArray(req.args) ? req.args : []))
          }
          const wasPromise = raw !== null && (typeof raw === 'object' || typeof raw === 'function') && typeof raw.then === 'function'
          const value = wasPromise ? await raw : raw
          atomicWriteJson(respPath, {
            ok: true,
            seq: req.seq,
            reqNonce: req.reqNonce,
            wasPromise,
            isUndefined: value === undefined,
            value: value === undefined ? null : value,
          })
        } catch (rpcErr) {
          atomicWriteJson(respPath, {
            ok: false,
            seq: req.seq,
            reqNonce: req.reqNonce,
            wasPromise: false,
            error: rpcErr instanceof Error ? rpcErr.message : String(rpcErr),
          })
        }
      }
      await sleep(2)
    }
    if (!receivedShutdown) {
      throw new Error('Stage 1 RPC loop timed out waiting for shutdown')
    }
  }

  const verifiedToolsSnapshot = [...registeredTrialTools]
  const isolateSymEnd = symbols?.isolate ?? Symbol.for('cordis.isolate')
  const rootSymEnd = symbols?.root ?? Symbol.for('cordis.root')
  const endStore = (trialCtx[rootSymEnd] ?? trialCtx)?.[isolateSymEnd] ?? {}
  const observedServicesSnapshot = Object.keys(endStore)
    .filter(s => !trialHostApiNames.has(s) && !(stubServices && Object.prototype.hasOwnProperty.call(stubServices, s)))
    .sort()
  await trialFiber.dispose()
  await trialCtx.fiber.dispose()
  trialFiberDisposed = trialFiber.state === 4
  cleanExit = true
  writeStdout(JSON.stringify({
    ok: true,
    nonce: markerNonce,
    registeredTrialTools: verifiedToolsSnapshot,
    observedServices: observedServicesSnapshot,
    trialFiberDisposed,
  }) + '\\n')
} catch (error) {
  if (hasIpc) {
    try { atomicWriteJson(join(ipcOutDir, 'exited.json'), { ok: false }) } catch {}
  }
  if (trialFiber !== undefined) {
    try { await trialFiber.dispose() } catch {}
    trialFiberDisposed = trialFiber.state === 4
  }
  try { await trialCtx.fiber.dispose() } catch {}
  writeStdout(JSON.stringify({
    ok: false,
    reason: error instanceof Error ? error.message : String(error),
    registeredTrialTools: [...registeredTrialTools],
    trialFiberDisposed,
  }) + '\\n')
  process.exit(1)
}
`

  private collectStage1ReadOnlyRoots(
  artifactDir: string,
  resolvedDeps?: ReadonlyMap<string, ResolvedPluginDep>,
): { realArtifactDir: string; readOnlyPaths: string[]; resolvePaths: string[] } {
  const realArtifactDir = realpathSync(artifactDir)
  const ro = new Set<string>([realArtifactDir])
  const resolvePaths = new Set<string>()

  const execDir = dirname(process.execPath)
  try {
    ro.add(realpathSync(execDir))
  } catch {
    ro.add(execDir)
  }
  const execParent = dirname(execDir)
  if (posix.basename(execDir) === 'bin' && existsSync(execParent)) {
    ro.add(execParent)
  }

  const req = createRequire(import.meta.url)
  try {
    const cordisPkg = realpathSync(req.resolve('@deepseek-ai/cordis/package.json'))
    const cordisDir = dirname(cordisPkg)
    ro.add(cordisDir)
    resolvePaths.add(cordisDir)
    let cur = cordisDir
    for (let i = 0; i < 6; i += 1) {
      const parent = dirname(cur)
      if (parent === cur) break
      const base = posix.basename(parent)
      if (base === 'node_modules' || base === '.pnpm') {
        ro.add(parent)
        resolvePaths.add(parent)
        if (base === '.pnpm') break
      }
      cur = parent
    }
  } catch {
    // Missing Cordis will fail closed in child trial.
  }

  if (resolvedDeps) {
    for (const dep of resolvedDeps.values()) {
      try {
        const realPkg = realpathSync(dep.pkgDir)
        ro.add(realPkg)
        resolvePaths.add(realPkg)
        const enclosing = dirname(realPkg)
        if (posix.basename(enclosing) === 'node_modules' || posix.basename(enclosing) === '.deps-cache') {
          ro.add(enclosing)
          resolvePaths.add(enclosing)
        }
      } catch {
        // Ignore missing optional dep resolution; validation already checked disk layout.
      }
    }
  }

  return {
    realArtifactDir,
    readOnlyPaths: [...ro].sort((a, b) => a.length - b.length || a.localeCompare(b)),
    resolvePaths: [...resolvePaths].sort((a, b) => a.length - b.length || a.localeCompare(b)),
  }
}

  private async runIsolatedTrialInDir(params: Readonly<{
    input: RayHotplugStageInput
    slug: string
    version: string
    kind: RayStatefulPluginKind
    compiledEntryFile: string
    artifactDir: string
    artifactDigest: string
    precondition: RayHotplugPrecondition
    declaredPermissions: RayHotplugDeclaredPermissions
    config: Record<string, unknown>
    trialTag: string
    resolvedDeps?: ReadonlyMap<string, ResolvedPluginDep>
  }>): Promise<{
    ok: boolean
    reason?: string
    verificationDigest?: string
    registeredTrialTools: readonly string[]
    observedServices: readonly string[]
    stubServices: Readonly<Record<string, { plain: Record<string, unknown>; methods: string[] }>>
    trialFiberDisposed: boolean
  }> {
    const stubServices: Record<string, { plain: Record<string, unknown>; methods: string[] }> = {}
    if (typeof params.input.trialSetup === 'function') {
      const probeCtx = new Context()
      const origProvide = probeCtx.provide.bind(probeCtx)
      probeCtx.provide = ((key: string, value: unknown) => {
        if (typeof key === 'string' && value !== null && typeof value === 'object') {
          const plain: Record<string, unknown> = {}
          const methods: string[] = []
          for (const prop of Object.keys(value as Record<string, unknown>)) {
            const propVal = (value as Record<string, unknown>)[prop]
            if (typeof propVal === 'function') {
              methods.push(prop)
            } else {
              try {
                plain[prop] = JSON.parse(JSON.stringify(propVal))
              } catch {
                // Skip non-JSON properties cleanly.
              }
            }
          }
          stubServices[key] = { plain, methods }
        }
        return origProvide(key as never, value as never)
      }) as typeof probeCtx.provide
      try {
        await params.input.trialSetup(probeCtx)
      } finally {
        try { await probeCtx.fiber.dispose() } catch { /* ignore */ }
      }
    }

    const tmpRoot = join(this.raySelf.rayHome, 'tmp')
    ensurePrivateDir(tmpRoot)
    const rawTrialRoot = join(tmpRoot, `stage1-${params.slug}-${randomUUID()}`)
    mkdirSync(rawTrialRoot, { recursive: true, mode: 0o700 })
    chmodSync(rawTrialRoot, 0o700)
    const realTrialRoot = realpathSync(rawTrialRoot)
    chmodSync(realTrialRoot, 0o700)

    const realTrialCwd = join(realTrialRoot, 'cwd')
    mkdirSync(realTrialCwd, { recursive: true, mode: 0o700 })
    chmodSync(realTrialCwd, 0o700)
    const trialStateRoot = join(realTrialCwd, '__ray_plugin_state')

    const runnerDir = join(realTrialRoot, 'runner')
    mkdirSync(runnerDir, { recursive: true, mode: 0o700 })
    chmodSync(runnerDir, 0o700)

    try {
      const { realArtifactDir, readOnlyPaths, resolvePaths } = this.collectStage1ReadOnlyRoots(
        params.artifactDir,
        params.resolvedDeps,
      )
      const compiledEntryPath = resolveArtifactEntryPath(realArtifactDir, params.compiledEntryFile)
      const runnerPath = join(runnerDir, '__ray_hotplug_trial.mjs')
      writeFileSync(runnerPath, RayStatefulHotplugRuntime.STAGE1_RUNNER_SCRIPT, { encoding: 'utf8', mode: 0o600 })
      chmodSync(runnerPath, 0o600)

      const hasIndependentVerify = typeof params.input.independentVerify === 'function'
      const ipcInDir = hasIndependentVerify ? join(realTrialRoot, 'ipc-in') : undefined
      const ipcOutDir = hasIndependentVerify ? join(realTrialRoot, 'ipc-out') : undefined
      if (ipcInDir !== undefined && ipcOutDir !== undefined) {
        mkdirSync(ipcInDir, { recursive: true, mode: 0o700 })
        chmodSync(ipcInDir, 0o700)
        mkdirSync(ipcOutDir, { recursive: true, mode: 0o700 })
        chmodSync(ipcOutDir, 0o700)
      }

      const markerNonce = randomUUID()
      const protectedCanonicalIds = [...new Set(RAY_SPINE_AND_KERNEL_PLUGIN_DENYLIST.map(s => s.trim().toLowerCase().replaceAll(/[^a-z0-9]/g, '')))]
      const stdinPayload = JSON.stringify({
        compiledEntryPath,
        entryFile: params.compiledEntryFile,
        artifactDir: realArtifactDir,
        slug: params.slug,
        version: params.version,
        config: params.config,
        trialTag: params.trialTag,
        stubServices,
        declaredPermissions: params.declaredPermissions,
        trialStateRoot,
        trialCwd: realTrialCwd,
        resolvePaths,
        protectedCanonicalIds,
        protectedHostServiceIds: [...PROTECTED_CANONICAL_HOST_ONLY_SERVICES],
        markerNonce,
        ...(ipcInDir !== undefined && ipcOutDir !== undefined ? { ipcInDir, ipcOutDir } : {}),
      })

      const { denyPaths: rawDenyPaths } = resolveUnifiedDenyPaths({
        rayHome: this.raySelf.rayHome,
        writableRoots: [realTrialCwd],
      })
      const denyPaths = rawDenyPaths
        .filter(d => !isPathInsideRoot(d, realArtifactDir) && !isPathInsideRoot(d, realTrialRoot) && d !== realArtifactDir && d !== realTrialRoot)

      let subDone: IsolatedSubprocessResult | undefined
      const subPromise = runIsolatedSubprocess({
        command: process.execPath,
        args: [runnerPath],
        cwd: realTrialCwd,
        env: {},
        stdin: stdinPayload,
        network: 'none',
        readOnlyPaths: [...readOnlyPaths, runnerDir, ...(ipcInDir !== undefined ? [ipcInDir] : [])],
        writablePaths: [realTrialCwd, ...(ipcOutDir !== undefined ? [ipcOutDir] : [])],
        denyPaths,
        requireDenyPaths: true,
        timeoutMs: hasIndependentVerify ? 30_000 : 20_000,
      }).then(res => {
        subDone = res
        return res
      })

      let verifyOutcome: { ok: boolean; reason?: string } | undefined
      let verifyError: unknown
      let ipcAnomalyError: string | undefined
      if (hasIndependentVerify && ipcInDir !== undefined && ipcOutDir !== undefined) {
        const readyPath = join(ipcOutDir, 'ready.json')
        const exitedPath = join(ipcOutDir, 'exited.json')
        const waitDeadline = Date.now() + 25_000
        let readyRes: ReadStage1IpcJsonResult = { exists: false }
        let exitedRes: ReadStage1IpcJsonResult = { exists: false }
        while (Date.now() < waitDeadline) {
          exitedRes = readRegularJsonNoFollow(exitedPath)
          if (exitedRes.exists) break
          readyRes = readRegularJsonNoFollow(readyPath)
          if (readyRes.exists) break
          if (subDone !== undefined) break
          await new Promise(resolveWait => setTimeout(resolveWait, 5))
        }

        if (exitedRes.exists) {
          ipcAnomalyError = exitedRes.valid
            ? 'Stage 1 sandboxed child exited before independentVerify ready'
            : exitedRes.reason
        } else if (!readyRes.exists) {
          ipcAnomalyError = 'Stage 1 independentVerify timed out waiting for sandboxed child ready signal'
        } else if (!readyRes.valid) {
          ipcAnomalyError = readyRes.reason
        } else {
          const readyVal = readyRes.value
          if (readyVal === null || typeof readyVal !== 'object' || Array.isArray(readyVal) || (readyVal as { ok?: unknown }).ok !== true) {
            ipcAnomalyError = 'Stage 1 IPC invalid ready payload'
          } else {
            const readyData = readyVal as {
              registeredTrialTools?: unknown
              services?: Record<string, { methods?: string[]; plain?: Record<string, unknown> }>
              modInfo?: Record<string, { kind?: string; value?: unknown }>
            }
            const readyRegisteredTools = Array.isArray(readyData.registeredTrialTools)
              ? readyData.registeredTrialTools.filter((item): item is string => typeof item === 'string')
              : []

            const verifyCtx = new Context()
            verifyCtx.baseUrl = pathToFileURL(`${realArtifactDir}/`).href
            verifyCtx.provide('tools' as never, { register: () => () => {} } as never)
            if (typeof params.input.trialSetup === 'function') {
              await params.input.trialSetup(verifyCtx)
            }

            const sleepBuf = new Int32Array(new SharedArrayBuffer(4))
            let rpcSeq = 0
            const invokeSandboxedRpc = (
              target: 'service' | 'mod',
              serviceName: string | undefined,
              method: string,
              args: readonly unknown[],
            ): unknown => {
              rpcSeq += 1
              const seq = rpcSeq
              const reqNonce = randomBytes(16).toString('hex')
              const respPath = join(ipcOutDir, `resp-${seq}.json`)
              try {
                atomicWriteHostJsonNoFollow(ipcInDir, `req-${seq}.json`, { seq, reqNonce, target, serviceName, method, args })
              } catch (writeErr) {
                const msg = `Stage 1 independentVerify IPC request write failed (${method}): ${writeErr instanceof Error ? writeErr.message : String(writeErr)}`
                ipcAnomalyError ??= msg
                throw new Error(msg)
              }
              const rpcDeadline = Date.now() + 15_000
              let respRes: ReadStage1IpcJsonResult = { exists: false }
              while (true) {
                respRes = readRegularJsonNoFollow(respPath)
                if (respRes.exists) break
                const exitedCheck = readRegularJsonNoFollow(exitedPath)
                if (exitedCheck.exists) {
                  const msg = exitedCheck.valid
                    ? `Stage 1 sandboxed child exited during independentVerify RPC (${method})`
                    : exitedCheck.reason
                  ipcAnomalyError ??= msg
                  throw new Error(msg)
                }
                if (subDone !== undefined) {
                  const msg = `Stage 1 sandboxed child exited during independentVerify RPC (${method})`
                  ipcAnomalyError ??= msg
                  throw new Error(msg)
                }
                if (Date.now() > rpcDeadline) {
                  const msg = `Stage 1 independentVerify RPC timed out (${method})`
                  ipcAnomalyError ??= msg
                  throw new Error(msg)
                }
                Atomics.wait(sleepBuf, 0, 0, 2)
              }
              try { unlinkSync(respPath) } catch { /* ignore */ }
              if (!respRes.valid) {
                ipcAnomalyError ??= respRes.reason
                throw new Error(respRes.reason)
              }
              if (
                respRes.value === null
                || typeof respRes.value !== 'object'
                || Array.isArray(respRes.value)
                || typeof (respRes.value as { ok?: unknown }).ok !== 'boolean'
                || (respRes.value as { seq?: unknown }).seq !== seq
                || (respRes.value as { reqNonce?: unknown }).reqNonce !== reqNonce
              ) {
                const msg = `Stage 1 IPC response nonce/payload mismatch (${method})`
                ipcAnomalyError ??= msg
                throw new Error(msg)
              }
              const resp = respRes.value as {
                ok: boolean
                wasPromise?: boolean
                isUndefined?: boolean
                value?: unknown
                error?: string
              }
              if (!resp.ok) {
                const err = new Error(resp.error ?? `Stage 1 RPC failed (${method})`)
                if (resp.wasPromise) return Promise.reject(err)
                throw err
              }
              const val = resp.isUndefined ? undefined : resp.value
              return resp.wasPromise ? Promise.resolve(val) : val
            }

            for (const [svcName, svcDesc] of Object.entries(readyData.services ?? {})) {
              if (svcName === 'tools' || svcName === '__proto__' || svcName === 'constructor' || svcName === 'prototype') {
                continue
              }
              if (verifyCtx.get(svcName as never, false) !== undefined) continue
              const proxySvc: Record<string, unknown> = Object.create(null) as Record<string, unknown>
              if (svcDesc?.plain && typeof svcDesc.plain === 'object') {
                for (const [pk, pv] of Object.entries(svcDesc.plain)) {
                  if (pk === '__proto__' || pk === 'constructor' || pk === 'prototype') continue
                  proxySvc[pk] = pv
                }
              }
              for (const methodName of svcDesc?.methods ?? []) {
                if (methodName === '__proto__' || methodName === 'constructor' || methodName === 'prototype') continue
                proxySvc[methodName] = (...args: unknown[]) => invokeSandboxedRpc('service', svcName, methodName, args)
              }
              verifyCtx.provide(svcName as never, proxySvc as never)
            }

            const proxyMod: Record<string, unknown> = {}
            for (const [exportName, desc] of Object.entries(readyData.modInfo ?? {})) {
              if (exportName === '__proto__' || exportName === 'constructor' || exportName === 'prototype') continue
              if (desc?.kind === 'function') {
                proxyMod[exportName] = (...args: unknown[]) => invokeSandboxedRpc('mod', undefined, exportName, args)
              } else if (desc?.kind === 'value') {
                proxyMod[exportName] = desc.value
              } else {
                proxyMod[exportName] = undefined
              }
            }

            try {
              verifyOutcome = normalizeProbeOutcome(
                await params.input.independentVerify(verifyCtx, { mod: proxyMod, registeredTools: readyRegisteredTools }),
              )
            } catch (err) {
              verifyError = err
            } finally {
              try {
                atomicWriteHostJsonNoFollow(ipcInDir, 'shutdown.json', { nonce: markerNonce })
              } catch (shutErr) {
                ipcAnomalyError ??= `Stage 1 shutdown signal failed: ${shutErr instanceof Error ? shutErr.message : String(shutErr)}`
              }
              try { await verifyCtx.fiber.dispose() } catch { /* ignore */ }
            }
          }
        }
      }

      const subRes = await subPromise

      if (ipcOutDir !== undefined) {
        const finalExited = readRegularJsonNoFollow(join(ipcOutDir, 'exited.json'))
        if (finalExited.exists) {
          ipcAnomalyError ??= finalExited.valid
            ? 'Stage 1 sandboxed child recorded abnormal exit during independentVerify'
            : finalExited.reason
        }
      }

      const lastLine = subRes.stdout.trim().split('\n').filter(Boolean).pop()
      let parsed: {
        ok?: unknown
        nonce?: unknown
        reason?: unknown
        registeredTrialTools?: unknown
        observedServices?: unknown
        trialFiberDisposed?: unknown
      } | undefined
      if (lastLine) {
        try {
          parsed = JSON.parse(lastLine) as typeof parsed
        } catch {
          parsed = undefined
        }
      }

      const registeredToolsFromChild = Array.isArray(parsed?.registeredTrialTools)
        ? parsed.registeredTrialTools.filter((item): item is string => typeof item === 'string')
        : []
      const observedServicesFromChild = Array.isArray(parsed?.observedServices)
        ? parsed.observedServices.filter((item): item is string => typeof item === 'string')
        : []
      const disposedFromChild = parsed?.trialFiberDisposed === true

      if (
        !subRes.sandboxed
        || subRes.status !== 'succeeded'
        || subRes.exitCode !== 0
        || parsed?.ok !== true
        || parsed?.nonce !== markerNonce
      ) {
        const reason = ipcAnomalyError
          ?? (typeof parsed?.reason === 'string' && parsed.reason.length > 0
            ? parsed.reason
            : (subRes.reason ?? `Stage 1 OS-isolated trial failed (exit=${subRes.exitCode ?? 'null'})${subRes.stderr ? `: ${subRes.stderr.trim()}` : ''}`))
        return {
          ok: false,
          reason,
          registeredTrialTools: registeredToolsFromChild,
          observedServices: observedServicesFromChild,
          stubServices,
          trialFiberDisposed: disposedFromChild,
        }
      }

      if (ipcAnomalyError !== undefined) {
        throw new Error(ipcAnomalyError)
      }
      if (verifyError !== undefined) {
        throw verifyError
      }
      if (hasIndependentVerify && !verifyOutcome?.ok) {
        throw new Error(`独立验收未通过：${verifyOutcome?.reason ?? 'failed'}`)
      }

      const verificationDigest = sha256Text(canonicalJson({
        slug: params.slug,
        version: params.version,
        kind: params.kind,
        artifactDigest: params.artifactDigest,
        precondition: params.precondition,
        permissions: params.declaredPermissions,
        verifiedTools: registeredToolsFromChild,
        verifiedAtStage: 'stage-1-trial',
      }))

      return {
        ok: true,
        verificationDigest,
        registeredTrialTools: registeredToolsFromChild,
        observedServices: observedServicesFromChild,
        stubServices,
        trialFiberDisposed: disposedFromChild,
      }
    } catch (error) {
      return {
        ok: false,
        reason: error instanceof Error ? error.message : String(error),
        registeredTrialTools: [],
        observedServices: [],
        stubServices,
        trialFiberDisposed: false,
      }
    } finally {
      try {
        rmSync(realTrialRoot, { recursive: true, force: true })
      } catch { /* ignore */ }
    }
  }

  /** Stage 1: Write source + immutable artifact and verify inside a disposable isolated child Cordis Context. */
  async stageAndTrialPlugin(input: RayHotplugStageInput): Promise<RayHotplugStageResult> {
    const db = this.assertOpen()
    const prep = this.preparePluginArtifact(input, { sourceDirForDeps: this.localSourceDirFor(input.slug.trim()) })
    if (!prep.ok) {
      return { ok: false, reason: prep.reason, registeredTrialTools: [], trialFiberDisposed: false }
    }
    const {
      slug,
      version,
      normalizedFiles,
      precondition,
      declaredPermissions,
      permissionsDigest,
      astGateDigest,
      config,
      compiledEntryFile,
      allArtifactFiles,
      resolvedDeps,
      artifactDigest,
      sourceDigest,
    } = prep

    const sourceDir = this.localSourceDirFor(slug)
    ensurePrivateDir(sourceDir)
    for (const file of normalizedFiles) {
      atomicWritePrivateText(join(sourceDir, file.path), file.content)
    }

    const slugArtifactsDir = join(this.artifactsRoot, slug)
    ensurePrivateDir(slugArtifactsDir)
    const artifactDir = join(slugArtifactsDir, `${version}-${artifactDigest.slice(0, 16)}`)
    let actualDeps: readonly RayHotplugResolvedDepRecord[]
    let actualDepsDigest: string
    try {
      ensurePrivateDir(artifactDir)
      for (const [relPath, content] of allArtifactFiles.entries()) {
        atomicWritePrivateText(join(artifactDir, relPath), content)
      }
      materializeArtifactNodeModules(artifactDir, resolvedDeps, this.raySelf.rayHome)
      validateArtifactNodeModules(artifactDir, this.raySelf.rayHome, [...resolvedDeps.values()].map(d => d.pkgDir))
      const verifiedDiskDigest = computeDirectoryFilesDigest(artifactDir)
      if (verifiedDiskDigest !== artifactDigest) {
        throw new Error(`plugin-control-plane: artifact digest verification failed on write for ${slug}`)
      }
      actualDeps = collectHotplugArtifactDependencies(artifactDir, this.raySelf.rayHome)
      actualDepsDigest = computeHotplugDependenciesDigest(actualDeps)
    } catch (error) {
      try { rmSync(artifactDir, { recursive: true, force: true }) } catch { /* ignore */ }
      return {
        ok: false,
        reason: error instanceof Error ? error.message : String(error),
        registeredTrialTools: [],
        trialFiberDisposed: false,
      }
    }

    const now = Date.now()
    const revisionId = `hotrev-${randomUUID()}`
    const sourceSnapshotJson = JSON.stringify(normalizedFiles)
    db.prepare(`
      INSERT INTO ray_hotplug_revisions (
        revision_id, slug, version, kind, entry_file, source_dir, artifact_dir,
        artifact_digest, verification_digest,
        dependencies_json, dependencies_digest, permissions_json, permissions_digest,
        ast_gate_digest, acceptance_contract_digest, admission_receipt_json, quarantine_reason,
        status, config_json, precondition_json,
        provenance_json, source_snapshot_json, rollback_reason, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, NULL, NULL, NULL, 'staged', ?, ?, NULL, ?, NULL, ?, ?)
    `).run(
      revisionId,
      slug,
      version,
      input.kind,
      compiledEntryFile,
      sourceDir,
      artifactDir,
      artifactDigest,
      JSON.stringify(actualDeps),
      actualDepsDigest,
      JSON.stringify(declaredPermissions),
      permissionsDigest,
      astGateDigest,
      JSON.stringify(config),
      JSON.stringify(precondition),
      sourceSnapshotJson,
      now,
      now,
    )

    const trial = await this.runIsolatedTrialInDir({
      input,
      slug,
      version,
      kind: input.kind,
      compiledEntryFile,
      artifactDir,
      artifactDigest,
      precondition,
      declaredPermissions,
      config,
      trialTag: revisionId,
      resolvedDeps,
    })

    if (!trial.ok || input._unsafeSkipAstGateForSandboxTestOnly === true) {
      const rejectReason = !trial.ok
        ? (trial.reason ?? 'unknown')
        : 'sandbox-probe-only-non-promotable'
      db.prepare(`
        UPDATE ray_hotplug_revisions
        SET status = 'rejected', rollback_reason = ?, updated_at = ?
        WHERE revision_id = ?
      `).run(rejectReason, Date.now(), revisionId)
      try {
        const proactive = this.hostCtx.get('assistantProactive' as never, false) as {
          rayRecordCandidateOutcome?: (entry: {
            candidateId: string
            kind: 'skill' | 'plugin' | 'tool' | 'repair'
            rootCause: string
            predictedImpact: string
            observedOutcome: string
            supplier: string
            disposition: 'adopted' | 'vetoed' | 'rolled_back' | 'rejected'
          }) => void
        } | undefined
        proactive?.rayRecordCandidateOutcome?.({
          candidateId: revisionId,
          kind: 'plugin',
          rootCause: rejectReason,
          predictedImpact: `隔离试用热插拔插件 plugin:${slug}@${version}`,
          observedOutcome: `Stage 1 验证拒绝：${rejectReason}`,
          supplier: 'self-hotplug',
          disposition: 'rejected',
        })
      } catch { /* ignore */ }
      return {
        ok: false,
        reason: rejectReason,
        registeredTrialTools: trial.registeredTrialTools,
        trialFiberDisposed: trial.trialFiberDisposed,
      }
    }

    const acceptanceContract = normalizeHotplugAcceptanceContract({
      protocol: RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
      slug,
      version,
      kind: input.kind,
      entryFile: compiledEntryFile,
      requiredServices: declaredPermissions.requiredServices,
      registeredTools: trial.registeredTrialTools,
      observedServices: trial.observedServices,
      probeMode: 'stage1-isolated-lifecycle-v1',
    })
    const acceptanceContractDigest = computeHotplugAcceptanceContractDigest(acceptanceContract)

    let admissionReceiptJson: string | null = null
    const verifier = this.getHostVerifierHandle()
    if (verifier !== undefined) {
      if (typeof verifier.whenReady === 'function') {
        try {
          await verifier.whenReady()
        } catch { /* let certify handle or fail closed */ }
      }
      if (typeof verifier.verifyAndCertifyHotplugPlugin !== 'function') {
        const reason = 'assistant-verifier-missing-hotplug-admission-api'
        db.prepare(`
          UPDATE ray_hotplug_revisions SET status = 'rejected', rollback_reason = ?, updated_at = ? WHERE revision_id = ?
        `).run(reason, Date.now(), revisionId)
        return {
          ok: false,
          reason,
          registeredTrialTools: trial.registeredTrialTools,
          trialFiberDisposed: trial.trialFiberDisposed,
        }
      }
      const cert = await verifier.verifyAndCertifyHotplugPlugin({
        slug,
        version,
        kind: input.kind,
        entryFile: compiledEntryFile,
        artifactDir,
        artifactDigest,
        sourceDigest,
        rayHome: this.raySelf.rayHome,
        declaredPermissions,
        acceptanceContract,
        expectedDependenciesDigest: actualDepsDigest,
        stubServices: trial.stubServices,
      })
      if (!cert.ok || cert.receipt === undefined) {
        const certReason = cert.reason ?? 'assistant-verifier-rejected-hotplug-admission'
        db.prepare(`
          UPDATE ray_hotplug_revisions SET status = 'rejected', rollback_reason = ?, updated_at = ? WHERE revision_id = ?
        `).run(certReason, Date.now(), revisionId)
        return {
          ok: false,
          reason: certReason,
          registeredTrialTools: trial.registeredTrialTools,
          trialFiberDisposed: trial.trialFiberDisposed,
        }
      }
      admissionReceiptJson = JSON.stringify(cert.receipt)
    }

    const settledAt = Date.now()
    db.prepare(`
      UPDATE ray_hotplug_revisions
      SET verification_digest = ?, acceptance_contract_digest = ?, admission_receipt_json = ?, status = 'trial_verified', updated_at = ?
      WHERE revision_id = ?
    `).run(trial.verificationDigest!, acceptanceContractDigest, admissionReceiptJson, settledAt, revisionId)

    const existingPlugin = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(slug) as unknown as PluginRow | undefined
    if (existingPlugin === undefined) {
      db.prepare(`
        INSERT INTO ray_hotplug_plugins (
          slug, kind, active_version, active_artifact_digest, previous_version, previous_artifact_digest,
          status, quarantine_reason, provenance_json, precondition_json, updated_at
        ) VALUES (?, ?, NULL, NULL, NULL, NULL, 'trial_verified', NULL, NULL, ?, ?)
      `).run(slug, input.kind, JSON.stringify(precondition), settledAt)
    }

    const updated = rowToRevision(
      db.prepare('SELECT * FROM ray_hotplug_revisions WHERE revision_id = ?').get(revisionId) as unknown as RevisionRow,
    )
    return {
      ok: true,
      revision: updated,
      registeredTrialTools: trial.registeredTrialTools,
      trialFiberDisposed: trial.trialFiberDisposed,
    }
  }

  /**
   * GUARD-inspired `[iff]` precondition refinement: tightens when a self-authored plugin may be active
   * and requires re-running Stage 1 trial verification before promotion.
   */
  async revisePrecondition(
    slug: string,
    input: Readonly<{ requiredServices?: readonly string[]; iffNote?: string; reason: string }>,
  ): Promise<RayHotplugStageResult> {
    const db = this.assertOpen()
    const latest = db.prepare(`
      SELECT * FROM ray_hotplug_revisions WHERE slug = ? ORDER BY created_at DESC, rowid DESC LIMIT 1
    `).get(slug) as unknown as RevisionRow | undefined
    if (latest === undefined) {
      return { ok: false, reason: `未找到插件 ${slug} 的源码修订`, registeredTrialTools: [], trialFiberDisposed: false }
    }
    const files: RayHotplugPluginFile[] = []
    const localSourceDir = existsSync(latest.source_dir) ? latest.source_dir : this.localSourceDirFor(slug)
    this.collectFilesRelative(localSourceDir, '', files)
    const sourceEntry = toSourceEntryFileCandidates(latest.entry_file).find(c => files.some(f => f.path === c))
      ?? latest.entry_file
    let basePermissions: Partial<RayHotplugDeclaredPermissions> | undefined
    if (latest.permissions_json) {
      try {
        const parsed = normalizeDeclaredPermissions(JSON.parse(latest.permissions_json))
        basePermissions = {
          ...parsed,
          ...(input.requiredServices === undefined ? {} : { requiredServices: input.requiredServices }),
        }
      } catch {
        basePermissions = undefined
      }
    }
    return this.stageAndTrialPlugin({
      slug: latest.slug,
      version: latest.version,
      kind: latest.kind,
      entryFile: sourceEntry,
      files,
      config: JSON.parse(latest.config_json) as Record<string, unknown>,
      precondition: {
        ...(input.requiredServices === undefined ? {} : { requiredServices: input.requiredServices }),
        ...(input.iffNote === undefined ? {} : { iffNote: input.iffNote }),
      },
      ...(basePermissions === undefined ? {} : { permissions: basePermissions }),
      reason: input.reason,
    })
  }

  private collectFilesRelative(root: string, relPrefix: string, out: RayHotplugPluginFile[]): void {
    const entries = readdirSync(join(root, relPrefix), { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      if (entry.isSymbolicLink()) continue
      const rel = relPrefix === '' ? entry.name : `${relPrefix}/${entry.name}`
      if (entry.isDirectory()) {
        this.collectFilesRelative(root, rel, out)
      } else if (entry.isFile()) {
        out.push({ path: rel, content: readFileSync(join(root, rel), 'utf8') })
      }
    }
  }

  /** Stage 2: Verify admission receipt, AST gate, artifact & dependencies, then hot-load into live Host. */
  async promotePluginLive(input: RayHotplugPromoteInput): Promise<RayHotplugPromoteResult> {
    const db = this.assertOpen()
    const slug = input.slug.trim()
    if (isProtectedSpineOrKernelId(slug)) {
      return { ok: false, promoted: false, reason: `RAY_HOTPLUG_DENIED: ${slug} 属于受保护脊髓/内核插件` }
    }

    const row = (input.version
      ? db.prepare(`
          SELECT * FROM ray_hotplug_revisions
          WHERE slug = ? AND version = ? AND status IN ('trial_verified', 'active', 'observing')
          ORDER BY created_at DESC, rowid DESC LIMIT 1
        `).get(slug, input.version)
      : db.prepare(`
          SELECT * FROM ray_hotplug_revisions
          WHERE slug = ? AND status = 'trial_verified'
          ORDER BY created_at DESC, rowid DESC LIMIT 1
        `).get(slug)) as unknown as RevisionRow | undefined

    if (row === undefined) {
      return { ok: false, promoted: false, reason: `插件 ${slug}${input.version ? `@${input.version}` : ''} 尚未通过 Stage 1 隔离试用验证` }
    }
    if (!row.verification_digest) {
      return { ok: false, promoted: false, reason: `插件 ${slug}@${row.version} 缺少独立验签摘要 verificationDigest` }
    }

    const pluginRow = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(slug) as unknown as PluginRow | undefined
    if (
      pluginRow !== undefined
      && pluginRow.active_version !== null
      && (pluginRow.status === 'active' || pluginRow.status === 'observing')
      && compareRayCapabilityVersions(row.version, pluginRow.active_version) < 0
    ) {
      return {
        ok: false,
        promoted: false,
        reason: `版本降级被拒绝：当前激活版本 ${pluginRow.active_version} 高于目标版本 ${row.version}（请使用 rollback 或 /veto 回退）`,
      }
    }

    const adm = await this.verifyAdmissionForLiveMount({ slug }, row)
    if (!adm.ok) {
      return { ok: false, promoted: false, reason: adm.reason }
    }
    const { artifactDir, declaredPermissions } = adm

    const precondition = JSON.parse(row.precondition_json) as RayHotplugPrecondition
    for (const svc of precondition.requiredServices ?? []) {
      const dep = this.hostCtx.get(svc as never, false)
      if (dep === undefined) {
        return {
          ok: false,
          promoted: false,
          reason: `precondition-unmet: 缺少前置服务 ${svc}（[iff] ${precondition.iffNote ?? svc}）`,
        }
      }
    }

    this.disposeDeferredMount(slug)
    const previousLive = this.liveFibers.get(slug)
    const previousVersionForDb = previousLive?.version ?? pluginRow?.active_version ?? null
    const previousDigestForDb = previousLive?.artifactDigest ?? pluginRow?.active_artifact_digest ?? null

    if (previousLive !== undefined) {
      await previousLive.fiber.dispose()
      this.liveFibers.delete(slug)
      this.clearMountedPluginTools(slug)
    }

    const entryPath = resolveArtifactEntryPath(artifactDir, row.entry_file)
    const config = JSON.parse(row.config_json) as Record<string, unknown>
    let liveFiber: { state: number; dispose: () => Promise<void>; inertia?: Promise<void> } | undefined
    let mod: Record<string, unknown> | undefined
    const beforeTools = this.snapshotVisibleToolNames()

    try {
      const liveUrl = `${pathToFileURL(entryPath).href}?live=${encodeURIComponent(`${row.version}-${row.artifact_digest.slice(0, 12)}`)}`
      mod = await import(liveUrl) as Record<string, unknown>
      const pluginExport = mod.default ?? mod
      assertCordisPluginContract(pluginExport, row.entry_file, mod)

      const promoteProvenance: RayCapabilityProvenance = input.provenance ?? (
        pluginRow?.provenance_json
          ? JSON.parse(pluginRow.provenance_json) as RayCapabilityProvenance
          : { origin: 'self', verificationDigest: row.verification_digest }
      )
      const wrappedExport = wrapHotplugPluginForCatalog(pluginExport, {
        slug,
        version: row.version,
        origin: promoteProvenance.origin === 'taught' ? 'taught' : 'self',
        permissions: declaredPermissions,
        pluginStateRoot: this.pluginStateRoot,
      })
      liveFiber = this.hostCtx.plugin(wrappedExport as never, effectivePluginConfig(pluginExport, config) as never) as unknown as {
        state: number
        dispose: () => Promise<void>
        inertia?: Promise<void>
      }
      await settleFiber(liveFiber)
      if (liveFiber.state === FIBER_FAILED) {
        throw new Error(`活进程加载插件 ${slug}@${row.version} 失败（Fiber state=FAILED）`)
      }

      this.liveFibers.set(slug, {
        revisionId: row.revision_id,
        slug,
        version: row.version,
        kind: row.kind,
        entryFile: row.entry_file,
        artifactDir,
        artifactDigest: row.artifact_digest,
        config,
        fiber: liveFiber,
      })
      this.trackMountedPluginTools(slug, row.version, beforeTools)

      if (typeof input.observationProbe === 'function') {
        const res = normalizeProbeOutcome(await input.observationProbe(this.hostCtx))
        if (!res.ok) {
          throw new Error(`观察期健康检查未通过：${res.reason ?? 'observation-probe-failed'}`)
        }
      }
    } catch (error) {
      const errMsg = error instanceof Error ? error.message : String(error)
      const rollback = await this.rollbackRevisionToPrevious({
        slug,
        failedRevisionId: row.revision_id,
        failedVersion: row.version,
        previousVersion: previousVersionForDb,
        previousArtifactDigest: previousDigestForDb,
        reason: `观察期退化自动无重启回滚：${errMsg}`,
      })
      return {
        ok: false,
        promoted: false,
        rolledBack: true,
        ...(rollback.restoredVersion === undefined ? {} : { restoredVersion: rollback.restoredVersion }),
        reason: errMsg,
      }
    }

    const now = Date.now()
    const provenance: RayCapabilityProvenance = input.provenance ?? {
      origin: 'self',
      verificationDigest: row.verification_digest,
    }
    const previousProvenanceForDb = previousVersionForDb !== null ? (pluginRow?.provenance_json ?? null) : null
    db.prepare(`
      UPDATE ray_hotplug_revisions
      SET status = 'observing', quarantine_reason = NULL, provenance_json = ?, updated_at = ?
      WHERE revision_id = ?
    `).run(JSON.stringify(provenance), now, row.revision_id)
    if (previousVersionForDb !== null) {
      db.prepare(`
        UPDATE ray_hotplug_revisions
        SET status = 'active'
        WHERE slug = ? AND version = ? AND revision_id != ? AND status = 'observing'
      `).run(slug, previousVersionForDb, row.revision_id)
    }

    db.prepare(`
      INSERT INTO ray_hotplug_plugins (
        slug, kind, active_version, active_artifact_digest, previous_version, previous_artifact_digest,
        status, quarantine_reason, provenance_json, previous_provenance_json, precondition_json, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, 'observing', NULL, ?, ?, ?, ?)
      ON CONFLICT(slug) DO UPDATE SET
        kind = excluded.kind,
        active_version = excluded.active_version,
        active_artifact_digest = excluded.active_artifact_digest,
        previous_version = excluded.previous_version,
        previous_artifact_digest = excluded.previous_artifact_digest,
        status = 'observing',
        quarantine_reason = NULL,
        provenance_json = excluded.provenance_json,
        previous_provenance_json = excluded.previous_provenance_json,
        precondition_json = excluded.precondition_json,
        updated_at = excluded.updated_at
    `).run(
      slug,
      row.kind,
      row.version,
      row.artifact_digest,
      previousVersionForDb,
      previousDigestForDb,
      JSON.stringify(provenance),
      previousProvenanceForDb,
      row.precondition_json,
      now,
    )

    const capEntry: RayHomeCapabilityEntry = {
      kind: 'plugin',
      version: row.version,
      active: true,
      provenance,
    }
    this.raySelf.registerCapability(`plugin:${slug}`, capEntry)
    this.raySelf.recordGrowthEvent({
      category: 'verified-pass',
      metricKey: `plugin:${slug}`,
      subjectId: row.revision_id,
      detail: { slug, version: row.version },
    })
    this.raySelf.recordAutobiography({
      kind: 'plugin-adopted',
      summary: `通过隔离 Trial 与独立验签准入，零重启热加载插件 plugin:${slug}@${row.version}。`,
      reason: input.reason?.trim() || `Stage 1 与独立签名准入通过（digest=${row.verification_digest.slice(0, 12)}）。`,
      targetRef: `plugin:${slug}`,
    })
    try {
      const proactive = this.hostCtx.get('assistantProactive' as never, false) as {
        rayRecordCandidateOutcome?: (entry: {
          candidateId: string
          kind: 'skill' | 'plugin' | 'tool' | 'repair'
          rootCause: string
          predictedImpact: string
          observedOutcome: string
          supplier: string
          disposition: 'adopted' | 'vetoed' | 'rolled_back' | 'rejected'
        }) => void
      } | undefined
      proactive?.rayRecordCandidateOutcome?.({
        candidateId: row.revision_id,
        kind: 'plugin',
        rootCause: input.reason?.trim() || 'Stage 1 与独立签名准入通过',
        predictedImpact: `热加载 plugin:${slug}@${row.version}`,
        observedOutcome: '已零重启晋升观察期',
        supplier: 'self-hotplug',
        disposition: 'adopted',
      })
    } catch { /* ignore */ }

    const updated = rowToRevision(
      db.prepare('SELECT * FROM ray_hotplug_revisions WHERE revision_id = ?').get(row.revision_id) as unknown as RevisionRow,
    )
    return { ok: true, promoted: true, revision: updated }
  }

  confirmObservedPlugin(slug: string): boolean {
    const db = this.assertOpen()
    const live = this.liveFibers.get(slug)
    if (live === undefined) return false
    const now = Date.now()
    db.prepare(`UPDATE ray_hotplug_revisions SET status = 'active', updated_at = ? WHERE revision_id = ?`).run(now, live.revisionId)
    db.prepare(`UPDATE ray_hotplug_plugins SET status = 'active', updated_at = ? WHERE slug = ?`).run(now, slug)
    return true
  }

  /** Stage 3: Live Cordis Fiber disposal rollback without Host restart, restoring prior verified immutable artifact when present. */
  async rollbackPluginLive(
    slug: string,
    reason = 'owner 或内核要求无重启回滚插件',
    options?: Readonly<{ purgeSourceIfNoPrevious?: boolean; isOwnerVeto?: boolean }>,
  ): Promise<RayHotplugRollbackResult> {
    const db = this.assertOpen()
    const pluginRow = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(slug) as unknown as PluginRow | undefined
    const live = this.liveFibers.get(slug)
    const activeVersion = live?.version ?? pluginRow?.active_version ?? undefined
    const activeRev = activeVersion
      ? db.prepare(`
          SELECT * FROM ray_hotplug_revisions
          WHERE slug = ? AND version = ? AND status IN ('observing', 'active')
          ORDER BY created_at DESC, rowid DESC LIMIT 1
        `).get(slug, activeVersion) as unknown as RevisionRow | undefined
      : undefined

    const res = await this.rollbackRevisionToPrevious({
      slug,
      ...(activeRev === undefined ? {} : { failedRevisionId: activeRev.revision_id }),
      ...(activeVersion === undefined ? {} : { failedVersion: activeVersion }),
      previousVersion: pluginRow?.previous_version ?? null,
      previousArtifactDigest: pluginRow?.previous_artifact_digest ?? null,
      reason,
      ...(options?.purgeSourceIfNoPrevious === true ? { purgeSourceIfNoPrevious: true } : {}),
      ...(options?.isOwnerVeto === true ? { isOwnerVeto: true } : {}),
    })
    return res
  }

  private async rollbackRevisionToPrevious(input: Readonly<{
    slug: string
    failedRevisionId?: string
    failedVersion?: string
    previousVersion: string | null
    previousArtifactDigest: string | null
    reason: string
    purgeSourceIfNoPrevious?: boolean
    isOwnerVeto?: boolean
  }>): Promise<RayHotplugRollbackResult> {
    const db = this.assertOpen()
    const now = Date.now()
    const pluginRowBefore = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(input.slug) as unknown as PluginRow | undefined
    const failedRev = input.failedRevisionId !== undefined
      ? db.prepare('SELECT * FROM ray_hotplug_revisions WHERE revision_id = ?').get(input.failedRevisionId) as unknown as RevisionRow | undefined
      : input.failedVersion !== undefined
        ? db.prepare('SELECT * FROM ray_hotplug_revisions WHERE slug = ? AND version = ? ORDER BY created_at DESC, rowid DESC LIMIT 1').get(input.slug, input.failedVersion) as unknown as RevisionRow | undefined
        : undefined
    const failedArtifactDir = failedRev !== undefined ? this.localArtifactDirFor(failedRev) : undefined

    this.disposeDeferredMount(input.slug)
    let disposed = false
    const currentLive = this.liveFibers.get(input.slug)
    if (currentLive !== undefined) {
      await currentLive.fiber.dispose()
      disposed = currentLive.fiber.state === FIBER_DISPOSED
      this.liveFibers.delete(input.slug)
    }
    this.clearMountedPluginTools(input.slug)

    if (input.failedRevisionId !== undefined) {
      db.prepare(`
        UPDATE ray_hotplug_revisions
        SET status = 'rolled_back', rollback_reason = ?, updated_at = ?
        WHERE revision_id = ?
      `).run(input.reason, now, input.failedRevisionId)
    }

    let restoredVersion: string | undefined
    if (input.previousVersion !== null && input.previousArtifactDigest !== null) {
      const prevRev = db.prepare(`
        SELECT * FROM ray_hotplug_revisions
        WHERE slug = ? AND version = ? AND artifact_digest = ?
        ORDER BY created_at DESC, rowid DESC LIMIT 1
      `).get(input.slug, input.previousVersion, input.previousArtifactDigest) as unknown as RevisionRow | undefined

      if (prevRev !== undefined) {
        const prevAdm = await this.verifyAdmissionForLiveMount({ slug: input.slug }, prevRev)
        if (!prevAdm.ok) {
          db.prepare(`
            UPDATE ray_hotplug_revisions
            SET status = 'quarantined', quarantine_reason = ?, updated_at = ?
            WHERE revision_id = ?
          `).run(prevAdm.reason, now, prevRev.revision_id)
        } else {
          const { artifactDir, declaredPermissions } = prevAdm
          const entryPath = resolveArtifactEntryPath(artifactDir, prevRev.entry_file)
          const config = JSON.parse(prevRev.config_json) as Record<string, unknown>
          const restoreUrl = `${pathToFileURL(entryPath).href}?restore=${encodeURIComponent(`${prevRev.version}-${randomUUID()}`)}`
          const mod = await import(restoreUrl) as Record<string, unknown>
          const pluginExport = mod.default ?? mod
          assertCordisPluginContract(pluginExport, prevRev.entry_file, mod)
          const beforeRestoreTools = this.snapshotVisibleToolNames()
          const restoreProvenance: RayCapabilityProvenance = pluginRowBefore?.previous_provenance_json
            ? JSON.parse(pluginRowBefore.previous_provenance_json) as RayCapabilityProvenance
            : prevRev.provenance_json
              ? JSON.parse(prevRev.provenance_json) as RayCapabilityProvenance
              : { origin: 'self', verificationDigest: prevRev.verification_digest ?? '' }
          const wrappedRestoreExport = wrapHotplugPluginForCatalog(pluginExport, {
            slug: input.slug,
            version: prevRev.version,
            origin: restoreProvenance.origin === 'taught' ? 'taught' : 'self',
            permissions: declaredPermissions,
            pluginStateRoot: this.pluginStateRoot,
          })
          const restoredFiber = this.hostCtx.plugin(wrappedRestoreExport as never, effectivePluginConfig(pluginExport, config) as never) as unknown as {
            state: number
            dispose: () => Promise<void>
            inertia?: Promise<void>
          }
          await settleFiber(restoredFiber)
          if (restoredFiber.state === FIBER_FAILED) {
            try { await restoredFiber.dispose() } catch { /* ignore */ }
            throw new Error(`回滚恢复插件 ${input.slug}@${prevRev.version} 失败（Fiber state=FAILED）`)
          }
          this.liveFibers.set(input.slug, {
            revisionId: prevRev.revision_id,
            slug: prevRev.slug,
            version: prevRev.version,
            kind: prevRev.kind,
            entryFile: prevRev.entry_file,
            artifactDir,
            artifactDigest: prevRev.artifact_digest,
            config,
            fiber: restoredFiber,
          })
          this.trackMountedPluginTools(input.slug, prevRev.version, beforeRestoreTools)
          if (prevRev.source_snapshot_json) {
            try {
              const parsedFiles = JSON.parse(prevRev.source_snapshot_json) as Array<{ path: string; content: string }>
              if (Array.isArray(parsedFiles) && parsedFiles.length > 0) {
                const sourceDir = this.localSourceDirFor(input.slug)
                rmSync(sourceDir, { recursive: true, force: true })
                ensurePrivateDir(sourceDir)
                for (const file of parsedFiles) {
                  if (typeof file?.path === 'string' && typeof file?.content === 'string') {
                    atomicWritePrivateText(join(sourceDir, normalizeRelativeFilePath(file.path)), file.content)
                  }
                }
              }
            } catch { /* ignore malformed historical snapshot */ }
          }
          if (failedArtifactDir !== undefined && failedArtifactDir !== artifactDir) {
            try { rmSync(failedArtifactDir, { recursive: true, force: true }) } catch { /* ignore */ }
          }
          let restoredProvenance: RayCapabilityProvenance = {
            origin: 'self',
            ...(prevRev.verification_digest ? { verificationDigest: prevRev.verification_digest } : {}),
          }
          const rawProvenanceJson = prevRev.provenance_json ?? pluginRowBefore?.previous_provenance_json ?? null
          if (rawProvenanceJson) {
            try {
              restoredProvenance = JSON.parse(rawProvenanceJson) as RayCapabilityProvenance
            } catch { /* fall back to default */ }
          }
          restoredVersion = prevRev.version
          db.prepare(`UPDATE ray_hotplug_revisions SET status = 'active', quarantine_reason = NULL, updated_at = ? WHERE revision_id = ?`).run(now, prevRev.revision_id)
          db.prepare(`
            UPDATE ray_hotplug_plugins
            SET active_version = ?, active_artifact_digest = ?, previous_version = NULL, previous_artifact_digest = NULL,
                provenance_json = ?, previous_provenance_json = NULL, status = 'active', quarantine_reason = NULL, updated_at = ?
            WHERE slug = ?
          `).run(prevRev.version, prevRev.artifact_digest, JSON.stringify(restoredProvenance), now, input.slug)
          this.raySelf.registerCapability(`plugin:${input.slug}`, {
            kind: 'plugin',
            version: prevRev.version,
            active: true,
            provenance: restoredProvenance,
          })
        }
      }
    }

    if (restoredVersion === undefined) {
      db.prepare(`
        UPDATE ray_hotplug_plugins
        SET active_version = NULL, active_artifact_digest = NULL, previous_version = NULL, previous_artifact_digest = NULL,
            previous_provenance_json = NULL, status = 'rolled_back', quarantine_reason = NULL, updated_at = ?
        WHERE slug = ?
      `).run(now, input.slug)
      if (input.purgeSourceIfNoPrevious === true) {
        try {
          rmSync(this.localSourceDirFor(input.slug), { recursive: true, force: true })
        } catch { /* ignore */ }
      }
      if (failedArtifactDir !== undefined) {
        try { rmSync(failedArtifactDir, { recursive: true, force: true }) } catch { /* ignore */ }
      }
      const slugArtifactsDir = join(this.artifactsRoot, input.slug)
      if (existsSync(slugArtifactsDir)) {
        try {
          if (readdirSync(slugArtifactsDir).length === 0) {
            rmSync(slugArtifactsDir, { recursive: true, force: true })
          }
        } catch { /* ignore */ }
      }
      const prevCap = this.raySelf.snapshot(0).manifest.capabilities[`plugin:${input.slug}`]
      this.raySelf.registerCapability(`plugin:${input.slug}`, {
        kind: 'plugin',
        version: input.failedVersion ?? prevCap?.version ?? '0.0.0',
        active: false,
        provenance: prevCap?.provenance ?? { origin: 'self' },
      })
    }

    this.raySelf.recordAutobiography({
      kind: 'rollback',
      summary: restoredVersion !== undefined
        ? `无重启释放 plugin:${input.slug}@${input.failedVersion ?? '?'} 作用域并回退至稳定版 ${restoredVersion}。`
        : `无重启释放 plugin:${input.slug}@${input.failedVersion ?? '?'} 作用域并停用该自创插件。`,
      reason: input.reason,
      targetRef: `plugin:${input.slug}`,
    })

    if (input.isOwnerVeto !== true) {
      try {
        this.raySelf.recordGrowthEvent({
          category: 'newly-regressed',
          metricKey: `plugin:${input.slug}`,
          subjectId: input.failedRevisionId ?? input.slug,
          detail: {
            slug: input.slug,
            ...(input.failedVersion === undefined ? {} : { version: input.failedVersion }),
            reason: input.reason,
          },
        })
      } catch { /* ignore */ }
    }

    const proactive = this.hostCtx.get('assistantProactive' as never, false) as {
      rayRecordCandidateOutcome?: (entry: {
        candidateId: string
        kind: 'skill' | 'plugin' | 'tool' | 'repair'
        rootCause: string
        predictedImpact: string
        observedOutcome: string
        supplier: string
        disposition: 'adopted' | 'vetoed' | 'rolled_back' | 'rejected'
      }) => void
    } | undefined
    try {
      proactive?.rayRecordCandidateOutcome?.({
        candidateId: input.failedRevisionId ?? `plugin:${input.slug}@${input.failedVersion ?? 'unknown'}`,
        kind: 'plugin',
        rootCause: input.reason,
        predictedImpact: `热加载 plugin:${input.slug}@${input.failedVersion ?? 'unknown'}`,
        observedOutcome: restoredVersion ? `已无重启回退至 ${restoredVersion}` : '已无重启卸载停用',
        supplier: 'self-hotplug',
        disposition: input.isOwnerVeto === true ? 'vetoed' : 'rolled_back',
      })
    } catch { /* ignore */ }

    return {
      ok: true,
      slug: input.slug,
      ...(input.failedVersion === undefined ? {} : { disposedVersion: input.failedVersion }),
      ...(restoredVersion === undefined ? {} : { restoredVersion }),
      liveFiberDisposed: disposed,
      reason: input.reason,
    }
  }

  /**
   * Explicitly re-run AST static gate + Stage 1 trial + independent Verifier Ed25519 certification
   * (and optionally promote live) for a quarantined/cloned/legacy plugin.
   */
  async reverifyQuarantinedPlugin(
    slugInput: string,
    options: Readonly<{
      promote?: boolean
      permissions?: Partial<RayHotplugDeclaredPermissions>
      reason?: string
    }> = {},
  ): Promise<RayHotplugPromoteResult> {
    const db = this.assertOpen()
    const slug = slugInput.trim()
    if (isProtectedSpineOrKernelId(slug)) {
      return { ok: false, promoted: false, reason: `RAY_HOTPLUG_DENIED: ${slug} 属于受保护脊髓/内核插件` }
    }
    const pluginRow = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(slug) as unknown as PluginRow | undefined
    const rev = (
      db.prepare(`
        SELECT * FROM ray_hotplug_revisions
        WHERE slug = ? AND status = 'quarantined'
        ORDER BY created_at DESC, rowid DESC LIMIT 1
      `).get(slug)
      ?? db.prepare(`
        SELECT * FROM ray_hotplug_revisions
        WHERE slug = ?
        ORDER BY created_at DESC, rowid DESC LIMIT 1
      `).get(slug)
    ) as unknown as RevisionRow | undefined

    if (rev === undefined) {
      return { ok: false, promoted: false, reason: `未找到插件 ${slug} 的可重验证修订记录` }
    }

    const files: RayHotplugPluginFile[] = []
    if (rev.source_snapshot_json) {
      try {
        const parsed = JSON.parse(rev.source_snapshot_json) as Array<{ path?: unknown; content?: unknown }>
        if (Array.isArray(parsed)) {
          for (const item of parsed) {
            if (typeof item?.path === 'string' && typeof item?.content === 'string') {
              files.push({ path: item.path, content: item.content })
            }
          }
        }
      } catch { /* fallback to source_dir below */ }
    }
    if (files.length === 0) {
      const localSourceDir = existsSync(rev.source_dir) ? rev.source_dir : this.localSourceDirFor(slug)
      if (!existsSync(localSourceDir)) {
        return { ok: false, promoted: false, reason: `缺少插件 ${slug} 的本地源码快照` }
      }
      this.collectFilesRelative(localSourceDir, '', files)
    }

    const sourceEntry = toSourceEntryFileCandidates(rev.entry_file).find(c => files.some(f => f.path === c))
      ?? rev.entry_file
    const config = JSON.parse(rev.config_json) as Record<string, unknown>
    const precondition = JSON.parse(rev.precondition_json) as RayHotplugPrecondition
    let permissions = options.permissions
    if (permissions === undefined && rev.permissions_json) {
      try {
        permissions = normalizeDeclaredPermissions(JSON.parse(rev.permissions_json))
      } catch {
        permissions = undefined
      }
    }

    const stageRes = await this.stageAndTrialPlugin({
      slug: rev.slug,
      version: rev.version,
      kind: rev.kind,
      entryFile: sourceEntry,
      files,
      config,
      precondition,
      ...(permissions === undefined ? {} : { permissions }),
      reason: options.reason ?? '显式独立重验证已隔离插件',
    })
    if (!stageRes.ok || stageRes.revision === undefined) {
      return { ok: false, promoted: false, reason: stageRes.reason ?? 'quarantined-reverify-stage-failed' }
    }
    if (stageRes.revision.admissionReceipt === undefined) {
      return { ok: false, promoted: false, reason: 'assistant-verifier-unavailable' }
    }
    if (options.promote === false) {
      return { ok: true, promoted: false, revision: stageRes.revision }
    }

    let provenance: RayCapabilityProvenance | undefined
    const rawProv = rev.provenance_json ?? pluginRow?.provenance_json
    if (rawProv) {
      try {
        const parsedProv = JSON.parse(rawProv) as RayCapabilityProvenance
        provenance = {
          ...parsedProv,
          ...(stageRes.revision.verificationDigest === undefined ? {} : { verificationDigest: stageRes.revision.verificationDigest }),
        }
      } catch {
        provenance = undefined
      }
    }
    return this.promotePluginLive({
      slug: rev.slug,
      version: stageRes.revision.version,
      ...(provenance === undefined ? {} : { provenance }),
      reason: options.reason ?? '显式独立重验证并恢复活插件',
    })
  }

  private hasLiveOrActivePlugin(slug: string): boolean {
    return this.liveFibers.has(slug)
      || this.deferredMountFibers.has(slug)
      || this.listPlugins().some(p => p.slug === slug && (p.status === 'active' || p.status === 'observing'))
      || this.getRevisions(slug).some(r => r.status === 'active' || r.status === 'observing')
  }

  private async handleOwnerVeto(input: Readonly<{
    targetEntryId?: string
    targetCapabilityId?: string
    reason: string
  }>): Promise<boolean> {
    const cap = input.targetCapabilityId
    if (typeof cap !== 'string' || !cap.startsWith('plugin:')) return false
    const slug = cap.slice('plugin:'.length).trim()
    if (!slug) return false
    if (!this.hasLiveOrActivePlugin(slug)) return false
    const res = await this.rollbackPluginLive(slug, `Owner 一轮否决：${input.reason}`, {
      purgeSourceIfNoPrevious: true,
      isOwnerVeto: true,
    })
    return res.ok
  }

  private async verifyTaughtPluginArtifact(spec: unknown): Promise<{
    ok: boolean
    verificationDigest?: string
    reason?: string
  }> {
    if (spec === null || typeof spec !== 'object') {
      return { ok: false, reason: 'invalid-taught-plugin-spec' }
    }
    const rec = spec as {
      slug?: string
      version?: string
      kind?: RayStatefulPluginKind
      entryFile?: string
      files?: readonly RayHotplugPluginFile[]
      config?: Record<string, unknown>
      precondition?: RayHotplugPrecondition
      permissions?: Partial<RayHotplugDeclaredPermissions>
    }
    if (typeof rec.slug !== 'string' || typeof rec.version !== 'string' || !Array.isArray(rec.files)) {
      return { ok: false, reason: 'incomplete-taught-plugin-spec' }
    }
    const stageInput: RayHotplugStageInput = {
      slug: rec.slug,
      version: rec.version,
      kind: rec.kind ?? 'service',
      ...(rec.entryFile === undefined ? {} : { entryFile: rec.entryFile }),
      files: rec.files,
      ...(rec.config === undefined ? {} : { config: rec.config }),
      ...(rec.precondition === undefined ? {} : { precondition: rec.precondition }),
      ...(rec.permissions === undefined ? {} : { permissions: rec.permissions }),
      reason: '传授包对端 Stage 1 独立重验证',
    }
    const prep = this.preparePluginArtifact(stageInput)
    if (!prep.ok) {
      return { ok: false, reason: prep.reason }
    }

    const trialRoot = join(this.raySelf.rayHome, 'tmp', `teach-trial-${prep.slug}-${randomUUID()}`)
    try {
      ensurePrivateDir(trialRoot)
      const trialArtifactDir = join(trialRoot, 'artifact')
      ensurePrivateDir(trialArtifactDir)
      for (const [relPath, content] of prep.allArtifactFiles.entries()) {
        atomicWritePrivateText(join(trialArtifactDir, relPath), content)
      }
      materializeArtifactNodeModules(trialArtifactDir, prep.resolvedDeps, this.raySelf.rayHome)
      validateArtifactNodeModules(
        trialArtifactDir,
        this.raySelf.rayHome,
        [...prep.resolvedDeps.values()].map(d => d.pkgDir),
      )
      const verifiedDiskDigest = computeDirectoryFilesDigest(trialArtifactDir)
      if (verifiedDiskDigest !== prep.artifactDigest) {
        return {
          ok: false,
          reason: `plugin-control-plane: artifact digest verification failed for taught plugin ${prep.slug}`,
        }
      }

      const trial = await this.runIsolatedTrialInDir({
        input: stageInput,
        slug: prep.slug,
        version: prep.version,
        kind: stageInput.kind,
        compiledEntryFile: prep.compiledEntryFile,
        artifactDir: trialArtifactDir,
        artifactDigest: prep.artifactDigest,
        precondition: prep.precondition,
        declaredPermissions: prep.declaredPermissions,
        config: prep.config,
        trialTag: `teach-${randomUUID()}`,
        resolvedDeps: prep.resolvedDeps,
      })
      if (!trial.ok) {
        return {
          ok: false,
          ...(trial.reason === undefined ? {} : { reason: trial.reason }),
        }
      }

      const verifier = this.getHostVerifierHandle()
      if (verifier !== undefined && typeof verifier.verifyAndCertifyHotplugPlugin === 'function') {
        if (typeof verifier.whenReady === 'function') {
          try { await verifier.whenReady() } catch { /* handled below */ }
        }
        const actualDeps = collectHotplugArtifactDependencies(trialArtifactDir, this.raySelf.rayHome)
        const expectedDependenciesDigest = computeHotplugDependenciesDigest(actualDeps)
        const acceptanceContract = normalizeHotplugAcceptanceContract({
          protocol: RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
          slug: prep.slug,
          version: prep.version,
          kind: stageInput.kind,
          entryFile: prep.compiledEntryFile,
          requiredServices: prep.declaredPermissions.requiredServices,
          registeredTools: trial.registeredTrialTools,
          observedServices: trial.observedServices,
          probeMode: 'stage1-isolated-lifecycle-v1',
        })
        const cert = await verifier.verifyAndCertifyHotplugPlugin({
          slug: prep.slug,
          version: prep.version,
          kind: stageInput.kind,
          entryFile: prep.compiledEntryFile,
          artifactDir: trialArtifactDir,
          artifactDigest: prep.artifactDigest,
          sourceDigest: prep.sourceDigest,
          rayHome: this.raySelf.rayHome,
          declaredPermissions: prep.declaredPermissions,
          acceptanceContract,
          expectedDependenciesDigest,
          stubServices: trial.stubServices,
        })
        if (!cert.ok || cert.receipt === undefined) {
          return {
            ok: false,
            reason: cert.reason ?? 'assistant-verifier-rejected-taught-plugin',
          }
        }
      }

      return {
        ok: true,
        ...(trial.verificationDigest === undefined ? {} : { verificationDigest: trial.verificationDigest }),
      }
    } catch (error) {
      return {
        ok: false,
        reason: error instanceof Error ? error.message : String(error),
      }
    } finally {
      try {
        rmSync(trialRoot, { recursive: true, force: true })
      } catch { /* ignore */ }
    }
  }

  private installTools(): void {
    try {
      const handle = this.hostCtx.inject(['tools'], (toolsCtx) => {
        const stageTrialTool = defineTool({
          name: 'ray_plugin_stage_trial',
          description: 'Stage a self-authored stateful plugin under <rayHome>/plugins and run isolated Stage 1 Cordis trial verification without modifying the live Host.',
          parameters: {
            slug: { type: 'string', required: true },
            version: { type: 'string', required: true },
            kind: { type: 'string', enum: ['service', 'channel', 'ui', 'tool'], required: true },
            entry_file: { type: 'string' },
            files_json: { type: 'string', required: true },
            required_services_json: { type: 'string' },
            permissions_json: { type: 'string' },
            reason: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.raySelf.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_plugin_stage_trial requires an active non-subagent Ray session')
            }
            const parsedFiles = JSON.parse(args.files_json) as RayHotplugPluginFile[]
            const requiredServices = args.required_services_json
              ? JSON.parse(args.required_services_json) as string[]
              : undefined
            const permissions = args.permissions_json
              ? JSON.parse(args.permissions_json) as Partial<RayHotplugDeclaredPermissions>
              : undefined
            const res = await this.stageAndTrialPlugin({
              slug: args.slug,
              version: args.version,
              kind: args.kind as RayStatefulPluginKind,
              ...(args.entry_file === undefined ? {} : { entryFile: args.entry_file }),
              files: parsedFiles,
              ...(requiredServices === undefined ? {} : { precondition: { requiredServices } }),
              ...(permissions === undefined ? {} : { permissions }),
              ...(args.reason === undefined ? {} : { reason: args.reason }),
            })
            return JSON.parse(JSON.stringify(res)) as Record<string, never>
          },
        })

        const promoteTool = defineTool({
          name: 'ray_plugin_promote',
          description: 'Hot-load a Stage 1 trial-verified self-authored plugin into the live Cordis Host without restart, automatically rolling back via Fiber disposal if live observation fails.',
          parameters: {
            slug: { type: 'string', required: true },
            version: { type: 'string' },
            reason: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.raySelf.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_plugin_promote requires an active non-subagent Ray session')
            }
            const res = await this.promotePluginLive({
              slug: args.slug,
              ...(args.version === undefined ? {} : { version: args.version }),
              ...(args.reason === undefined ? {} : { reason: args.reason }),
            })
            return JSON.parse(JSON.stringify(res)) as Record<string, never>
          },
        })

        const rollbackTool = defineTool({
          name: 'ray_plugin_rollback',
          description: 'Dispose a live self-authored plugin Cordis Fiber without Host restart and restore the previous verified immutable version.',
          parameters: {
            slug: { type: 'string', required: true },
            reason: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.raySelf.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_plugin_rollback requires an active non-subagent Ray session')
            }
            const res = await this.rollbackPluginLive(args.slug, args.reason)
            return JSON.parse(JSON.stringify(res)) as Record<string, never>
          },
        })

        const reverifyTool = defineTool({
          name: 'ray_plugin_reverify',
          description: 'Explicitly re-run AST gate, Stage 1 trial, and independent Verifier Ed25519 certification for a quarantined/cloned plugin and optionally promote live.',
          parameters: {
            slug: { type: 'string', required: true },
            promote: { type: 'boolean' },
            permissions_json: { type: 'string' },
            reason: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.raySelf.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_plugin_reverify requires an active non-subagent Ray session')
            }
            const permissions = args.permissions_json
              ? JSON.parse(args.permissions_json) as Partial<RayHotplugDeclaredPermissions>
              : undefined
            const res = await this.reverifyQuarantinedPlugin(args.slug, {
              ...(typeof args.promote === 'boolean' ? { promote: args.promote } : {}),
              ...(permissions === undefined ? {} : { permissions }),
              ...(args.reason === undefined ? {} : { reason: args.reason }),
            })
            return JSON.parse(JSON.stringify(res)) as Record<string, never>
          },
        })

        const listTool = defineTool({
          name: 'ray_plugin_list',
          description: 'List staged, observing, active, quarantined, and rolled-back self-authored Ray hot-pluggable plugins.',
          parameters: {
            slug: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.raySelf.isRayOwnedSession(exec.agent)) {
              throw new Error('ray_plugin_list requires an active non-subagent Ray session')
            }
            return JSON.parse(JSON.stringify({
              plugins: this.listPlugins(),
              ...(args.slug ? { revisions: this.getRevisions(args.slug) } : {}),
            })) as Record<string, never>
          },
        })

        const when = (activation: { agent?: unknown }) => this.raySelf.isRayOwnedSession(activation.agent)
        const authorize = (exec: ToolExecution) => this.raySelf.isRayOwnedSession(exec.agent)
        const registered: Array<() => void> = []
        for (const def of [stageTrialTool, promoteTool, rollbackTool, reverifyTool, listTool]) {
          registered.push(registerCatalogAwareTool(toolsCtx, { plugin: 'plugin-control-plane', resident: false }, def, { when }))
          registered.push(this.policy.registerPreauthorizedTool(
            this.callerCtx,
            def as unknown as ReturnType<typeof defineTool>,
            authorize,
            { denialReason: 'plugin-control-plane: Ray hotplug tool requires an active non-subagent Ray session' },
          ))
        }
        const cleanup = () => {
          for (const d of registered.splice(0).reverse()) {
            try { d() } catch { /* ignore */ }
          }
        }
        toolsCtx.effect?.(() => cleanup)
        return cleanup
      })
      if (typeof (handle as { dispose?: unknown })?.dispose === 'function') {
        this.disposers.push(() => { void (handle as { dispose: () => unknown }).dispose() })
      }
    } catch {
      // Ignore when Host context lacks tools service.
    }
  }
}

/** Lightweight Cordis service wrapper so Ray Hosts without full control-plane trust.json still enable P5 staged hotplug. */
export class RayStatefulHotplugService extends Service {
  static inject = ['assistantPolicy']
  private runtime: RayStatefulHotplugRuntime | undefined
  private readonly readyPromise: Promise<void>

  constructor(ctx: Context) {
    super(ctx, 'rayHotplug' as never)
    const policy = ctx.get('assistantPolicy' as never) as AssistantPolicyService | undefined
    const raySelf = policy?.raySelf
    if (policy !== undefined && raySelf !== undefined) {
      let stopped = false
      const init = async () => {
        await raySelf.whenReady()
        if (stopped) return
        const runtime = new RayStatefulHotplugRuntime({
          hostCtx: ctx,
          callerCtx: this.ctx,
          policy,
          raySelf,
        })
        await runtime.whenReady()
        if (stopped) {
          await runtime.close()
          return
        }
        this.runtime = runtime
      }
      this.readyPromise = init()
      ctx.effect(() => {
        return async () => {
          stopped = true
          await this.runtime?.close()
          this.runtime = undefined
        }
      }, 'dsh-ray-stateful-hotplug.runtime')
    } else {
      this.readyPromise = Promise.resolve()
    }
  }

  whenReady(): Promise<void> {
    return this.readyPromise
  }

  getRuntime(): RayStatefulHotplugRuntime | undefined {
    return this.runtime
  }
}
