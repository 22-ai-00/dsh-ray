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
import { Context, Service, symbols } from '@deepseek-ai/cordis'
import { defineTool, type ToolExecution } from '@deepseek-ai/dsh-tools'
import {
  commandReferencesRayProtectedPath,
  compareRayCapabilityVersions,
  getRayProtectedPaths,
  isPathInsideRoot,
  registerCatalogAwareTool,
  type RayCapabilityProvenance,
  type RayHomeCapabilityEntry,
} from '@dsh-ray/assistant-growth-contract'
import { runIsolatedSubprocess, type IsolatedSubprocessResult } from '@dsh-ray/assistant-isolation'
import type { AssistantPolicyService, RayHomeRuntime } from '@dsh-ray/assistant-policy'
import {
  compilePluginFiles,
  computeDirectoryFilesDigest,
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
  readonly reason?: string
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
    if (normText.includes(credentialsRoot) || CREDENTIAL_CONTENT_RE.test(text)) {
      return `RAY_HOTPLUG_DENIED: 插件文件 ${file.path} 包含凭据目录或钥匙串访问特征，拒绝自创插件读取凭据。`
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
    status: row.status,
    config: JSON.parse(row.config_json) as Record<string, unknown>,
    precondition: JSON.parse(row.precondition_json) as RayHotplugPrecondition,
    ...(row.rollback_reason === null ? {} : { rollbackReason: row.rollback_reason }),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

function wrapHotplugCatalogContext(
  ctx: Context,
  meta: Readonly<{ slug: string; version: string; origin: 'self' | 'taught' }>,
): Context {
  const wrapToolsRuntime = (tools: unknown) => {
    if (tools === null || typeof tools !== 'object' || typeof (tools as { register?: unknown }).register !== 'function') {
      return tools
    }
    return new Proxy(tools as Record<string, unknown>, {
      get(target, prop, receiver) {
        if (prop === 'register') {
          return (definition: unknown, options?: unknown) =>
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
              options as Parameters<typeof registerCatalogAwareTool>[3],
            )
        }
        const value = Reflect.get(target, prop, receiver)
        return typeof value === 'function' ? value.bind(target) : value
      },
    })
  }
  return new Proxy(ctx as unknown as Record<string, unknown>, {
    get(target, prop, receiver) {
      if (prop === 'tools') {
        return wrapToolsRuntime(Reflect.get(target, prop, target))
      }
      if (prop === 'get') {
        return (name: string, required?: boolean) => {
          const val = (target.get as (n: string, r?: boolean) => unknown)(name, required)
          return name === 'tools' ? wrapToolsRuntime(val) : val
        }
      }
      if (prop === 'inject') {
        return (deps: unknown, cb: unknown, ...rest: unknown[]) => {
          const wrappedCb = typeof cb === 'function'
            ? (depCtx: Context, ...args: unknown[]) =>
                (cb as (...a: unknown[]) => unknown)(wrapHotplugCatalogContext(depCtx, meta), ...args)
            : cb
          return (target.inject as (...a: unknown[]) => unknown)(deps, wrappedCb, ...rest)
        }
      }
      const value = Reflect.get(target, prop, receiver)
      return typeof value === 'function' ? value.bind(target) : value
    },
  }) as unknown as Context
}

function wrapHotplugPluginForCatalog(
  pluginExport: unknown,
  meta: Readonly<{ slug: string; version: string; origin: 'self' | 'taught' }>,
): unknown {
  if (typeof pluginExport === 'function') {
    const protoDesc = Object.getOwnPropertyDescriptor(pluginExport, 'prototype')
    if (protoDesc !== undefined && protoDesc.writable === false) {
      return class WrappedCatalogHotplugPlugin extends (pluginExport as new (ctx: Context, cfg: unknown) => object) {
        constructor(fiberCtx: Context, cfg: unknown) {
          super(wrapHotplugCatalogContext(fiberCtx, meta), cfg)
        }
      }
    }
    const wrappedFn: ((fiberCtx: Context, cfg: unknown) => unknown) & {
      inject?: unknown
      Config?: unknown
    } = (fiberCtx: Context, cfg: unknown) =>
      (pluginExport as (c: Context, cfg: unknown) => unknown)(wrapHotplugCatalogContext(fiberCtx, meta), cfg)
    if ((pluginExport as { inject?: unknown }).inject !== undefined) {
      wrappedFn.inject = (pluginExport as { inject?: unknown }).inject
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
    return {
      ...expObj,
      apply(fiberCtx: Context, cfg: unknown) {
        return expObj.apply(wrapHotplugCatalogContext(fiberCtx, meta), cfg)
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
    this.dbPath = join(pluginsDir, 'hotplug.sqlite')
    ensurePrivateDir(pluginsDir)
    ensurePrivateDir(this.sourcesRoot)
    ensurePrivateDir(this.artifactsRoot)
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
    this.bootPromise = options.autoMountOnBoot === false
      ? Promise.resolve()
      : this.mountPersistedPlugins()
  }

  whenReady(): Promise<void> {
    return this.bootPromise
  }

  private snapshotVisibleToolNames(): Set<string> {
    try {
      const tools = this.hostCtx.get('tools' as never, false) as {
        view?: (scope?: unknown) => { visible?: Map<string, unknown> }
      } | undefined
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
    const pluginCols = new Set((db.prepare('PRAGMA table_info(ray_hotplug_plugins)').all() as Array<{ name: string }>).map(c => c.name))
    if (!pluginCols.has('previous_provenance_json')) db.exec('ALTER TABLE ray_hotplug_plugins ADD COLUMN previous_provenance_json TEXT;')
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
          artifact_digest, verification_digest, status, config_json, precondition_json,
          provenance_json, source_snapshot_json, rollback_reason, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
            status, provenance_json, previous_provenance_json, precondition_json, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `).run(
          p.slug,
          p.kind,
          p.active_version,
          p.active_artifact_digest,
          p.previous_version,
          p.previous_artifact_digest,
          p.status,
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

  private ensureArtifactDependenciesMaterialized(artifactDir: string): boolean {
    const pkgPath = join(artifactDir, 'package.json')
    if (!existsSync(pkgPath)) return false
    const nmDir = join(artifactDir, 'node_modules')
    const hasNm = existsSync(nmDir)
    let pkgJson: Record<string, unknown> = {}
    try {
      pkgJson = JSON.parse(readFileSync(pkgPath, 'utf8')) as Record<string, unknown>
    } catch {
      return false
    }
    const deps = pkgJson.dependencies !== null && typeof pkgJson.dependencies === 'object' && !Array.isArray(pkgJson.dependencies)
      ? pkgJson.dependencies as Record<string, unknown>
      : {}
    const needsMaterialize = !hasNm
      || !existsSync(join(nmDir, '@deepseek-ai', 'cordis'))
      || Object.keys(deps).some(dep => !existsSync(join(nmDir, dep)))
    if (!needsMaterialize) return false
    const resolvedDeps = resolvePluginDependencies(pkgJson, this.raySelf.rayHome)
    materializeArtifactNodeModules(artifactDir, resolvedDeps, this.raySelf.rayHome)
    return true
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

  private verifyPersistedRevisionArtifact(pluginRow: PluginRow, rev: RevisionRow): string {
    if (!rev.verification_digest) {
      throw new Error(`missing verification_digest for ${pluginRow.slug}@${rev.version}`)
    }
    const artifactDir = this.localArtifactDirFor(rev)
    if (!existsSync(artifactDir)) {
      throw new Error(`missing artifact_dir for ${pluginRow.slug}@${rev.version}`)
    }
    validateArtifactNodeModules(artifactDir, this.raySelf.rayHome)
    if (this.ensureArtifactDependenciesMaterialized(artifactDir)) {
      validateArtifactNodeModules(artifactDir, this.raySelf.rayHome)
    }
    const actualDigest = computeDirectoryFilesDigest(artifactDir)
    if (actualDigest !== rev.artifact_digest) {
      throw new Error(`artifact_digest mismatch for ${pluginRow.slug}@${rev.version}`)
    }
    return artifactDir
  }

  private async mountVerifiedRevisionAsync(pluginRow: PluginRow, rev: RevisionRow, tag: string): Promise<void> {
    if (this.closed || this.liveFibers.has(pluginRow.slug)) return
    const artifactDir = this.verifyPersistedRevisionArtifact(pluginRow, rev)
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

  private mountVerifiedRevisionSync(pluginRow: PluginRow, rev: RevisionRow, tag: string): void {
    if (this.closed || this.liveFibers.has(pluginRow.slug)) return
    const artifactDir = this.verifyPersistedRevisionArtifact(pluginRow, rev)
    const entryPath = resolveArtifactEntryPath(artifactDir, rev.entry_file)
    const syncRes = loadPluginModuleSync(entryPath, artifactDir)
    if (!syncRes.ok) {
      void this.mountVerifiedRevisionAsync(pluginRow, rev, tag).catch((err) => {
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
    const catalogMeta = {
      slug: rev.slug,
      version: rev.version,
      origin: (provenanceForSync.origin === 'taught' ? 'taught' : 'self') as 'self' | 'taught',
    }
    const invokeSyncBody = (fiberCtx: Context, resolvedCfg: unknown): unknown => {
      const wrappedCtx = wrapHotplugCatalogContext(fiberCtx, catalogMeta)
      if (typeof pluginExport === 'function') {
        const protoDesc = Object.getOwnPropertyDescriptor(pluginExport, 'prototype')
        if (protoDesc !== undefined && protoDesc.writable === false) {
          const instance = new (pluginExport as new (ctx: Context, cfg: unknown) => Record<symbol, unknown>)(wrappedCtx, resolvedCfg)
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
    const syncWrapper = {
      ...(typeof expObj.name === 'string' && expObj.name !== 'apply' ? { name: expObj.name } : {}),
      ...(expObj.inject !== undefined ? { inject: expObj.inject } : {}),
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
        await this.mountVerifiedRevisionAsync(freshPlugin, rev, 'cold-deferred')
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

      try {
        this.verifyPersistedRevisionArtifact(pluginRow, rev)
        const precondition = JSON.parse(rev.precondition_json) as RayHotplugPrecondition
        const requiredServices = (precondition.requiredServices ?? []).map(s => s.trim()).filter(Boolean)
        const allReady = requiredServices.every(svc => this.hostCtx.get(svc as never, true) !== undefined)
        if (allReady) {
          await this.mountVerifiedRevisionAsync(pluginRow, rev, 'cold')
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

      try {
        this.verifyPersistedRevisionArtifact(pluginRow, rev)
        const precondition = JSON.parse(rev.precondition_json) as RayHotplugPrecondition
        const requiredServices = (precondition.requiredServices ?? []).map(s => s.trim()).filter(Boolean)
        const allReady = requiredServices.every(svc => this.hostCtx.get(svc as never, true) !== undefined)
        if (allReady) {
          this.mountVerifiedRevisionSync(pluginRow, rev, 'clone')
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
        config: Record<string, unknown>
        compiledEntryFile: string
        allArtifactFiles: Map<string, string>
        resolvedDeps: Map<string, ResolvedPluginDep>
        artifactDigest: string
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

    let compiledEntryFile: string
    let allArtifactFiles: Map<string, string>
    let resolvedDeps: ReturnType<typeof resolvePluginDependencies>
    try {
      resolvedDeps = resolvePluginDependencies(pkgJsonObj, this.raySelf.rayHome, { sourceDir })
      const compiled = compilePluginFiles({
        slug,
        version,
        entryFile: sourceEntryFile,
        files: normalizedFiles,
        resolvedDeps,
      })
      compiledEntryFile = compiled.compiledEntryFile
      allArtifactFiles = new Map(compiled.compiledFiles)
    } catch (error) {
      return {
        ok: false,
        reason: error instanceof Error ? error.message : String(error),
      }
    }
    allArtifactFiles.set('.precondition.json', `${JSON.stringify(precondition)}\n`)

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
      config,
      compiledEntryFile,
      allArtifactFiles,
      resolvedDeps,
      artifactDigest,
    }
  }

  private static readonly STAGE1_RUNNER_SCRIPT = `
import { existsSync, readdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { join } from 'node:path'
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
  resolvePaths,
  protectedCanonicalIds,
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
const protectedSet = new Set(protectedCanonicalIds ?? [])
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

const trialCtx = new Context()
trialCtx.baseUrl = pathToFileURL(artifactDir + '/').href
const registeredTrialTools = []
trialCtx.provide('tools', {
  register: (def) => {
    const toolName = typeof def?.name === 'string' ? def.name : 'unknown'
    registeredTrialTools.push(toolName)
    return () => {
      const idx = registeredTrialTools.indexOf(toolName)
      if (idx >= 0) registeredTrialTools.splice(idx, 1)
    }
  },
})

for (const [svcName, svcInfo] of Object.entries(stubServices ?? {})) {
  const stub = { ...(svcInfo?.plain ?? {}) }
  for (const methodName of svcInfo?.methods ?? []) {
    stub[methodName] = () => undefined
  }
  trialCtx.provide(svcName, stub)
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
    const store = trialCtx.root?.[isolateSym] ?? {}
    const services = {}
    for (const svcName of Object.keys(store)) {
      if (svcName === 'tools') continue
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
            const svc = trialCtx.get(req.serviceName, false)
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
  await trialFiber.dispose()
  await trialCtx.fiber.dispose()
  trialFiberDisposed = trialFiber.state === 4
  cleanExit = true
  writeStdout(JSON.stringify({
    ok: true,
    nonce: markerNonce,
    registeredTrialTools: verifiedToolsSnapshot,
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
    config: Record<string, unknown>
    trialTag: string
    resolvedDeps?: ReadonlyMap<string, ResolvedPluginDep>
  }>): Promise<{
    ok: boolean
    reason?: string
    verificationDigest?: string
    registeredTrialTools: readonly string[]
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
        resolvePaths,
        protectedCanonicalIds,
        markerNonce,
        ...(ipcInDir !== undefined && ipcOutDir !== undefined ? { ipcInDir, ipcOutDir } : {}),
      })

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
        denyPaths: getRayProtectedPaths(this.raySelf.rayHome),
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
        verifiedTools: registeredToolsFromChild,
        verifiedAtStage: 'stage-1-trial',
      }))

      return {
        ok: true,
        verificationDigest,
        registeredTrialTools: registeredToolsFromChild,
        trialFiberDisposed: disposedFromChild,
      }
    } catch (error) {
      return {
        ok: false,
        reason: error instanceof Error ? error.message : String(error),
        registeredTrialTools: [],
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
      config,
      compiledEntryFile,
      allArtifactFiles,
      resolvedDeps,
      artifactDigest,
    } = prep

    const sourceDir = this.localSourceDirFor(slug)
    ensurePrivateDir(sourceDir)
    for (const file of normalizedFiles) {
      atomicWritePrivateText(join(sourceDir, file.path), file.content)
    }

    const slugArtifactsDir = join(this.artifactsRoot, slug)
    ensurePrivateDir(slugArtifactsDir)
    const artifactDir = join(slugArtifactsDir, `${version}-${artifactDigest.slice(0, 16)}`)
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
        artifact_digest, verification_digest, status, config_json, precondition_json,
        provenance_json, source_snapshot_json, rollback_reason, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 'staged', ?, ?, NULL, ?, NULL, ?, ?)
    `).run(
      revisionId,
      slug,
      version,
      input.kind,
      compiledEntryFile,
      sourceDir,
      artifactDir,
      artifactDigest,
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
      config,
      trialTag: revisionId,
      resolvedDeps,
    })

    if (!trial.ok) {
      db.prepare(`
        UPDATE ray_hotplug_revisions
        SET status = 'rejected', rollback_reason = ?, updated_at = ?
        WHERE revision_id = ?
      `).run(trial.reason ?? 'unknown', Date.now(), revisionId)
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
          rootCause: trial.reason ?? 'stage1-trial-failed',
          predictedImpact: `隔离试用热插拔插件 plugin:${slug}@${version}`,
          observedOutcome: `Stage 1 验证拒绝：${trial.reason ?? 'unknown'}`,
          supplier: 'self-hotplug',
          disposition: 'rejected',
        })
      } catch { /* ignore */ }
      return {
        ok: false,
        ...(trial.reason === undefined ? {} : { reason: trial.reason }),
        registeredTrialTools: trial.registeredTrialTools,
        trialFiberDisposed: trial.trialFiberDisposed,
      }
    }

    const settledAt = Date.now()
    db.prepare(`
      UPDATE ray_hotplug_revisions
      SET verification_digest = ?, status = 'trial_verified', updated_at = ?
      WHERE revision_id = ?
    `).run(trial.verificationDigest!, settledAt, revisionId)

    const existingPlugin = db.prepare('SELECT * FROM ray_hotplug_plugins WHERE slug = ?').get(slug) as unknown as PluginRow | undefined
    if (existingPlugin === undefined) {
      db.prepare(`
        INSERT INTO ray_hotplug_plugins (
          slug, kind, active_version, active_artifact_digest, previous_version, previous_artifact_digest,
          status, provenance_json, precondition_json, updated_at
        ) VALUES (?, ?, NULL, NULL, NULL, NULL, 'trial_verified', NULL, ?, ?)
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

  /** Stage 2: Check precondition & verification digest, then hot-load into the live Host Context without restarting. */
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

    const artifactDir = this.localArtifactDirFor(row)
    try {
      const pkgPath = join(artifactDir, 'package.json')
      if (existsSync(pkgPath)) {
        const pkg = JSON.parse(readFileSync(pkgPath, 'utf8')) as { name?: unknown }
        if (typeof pkg?.name === 'string' && isProtectedSpineOrKernelId(pkg.name)) {
          return { ok: false, promoted: false, reason: `RAY_HOTPLUG_DENIED: 包名 ${pkg.name} 属于受保护脊髓/内核范围` }
        }
      }
      validateArtifactNodeModules(artifactDir, this.raySelf.rayHome)
      if (this.ensureArtifactDependenciesMaterialized(artifactDir)) {
        validateArtifactNodeModules(artifactDir, this.raySelf.rayHome)
      }
      const actualDigest = computeDirectoryFilesDigest(artifactDir)
      if (actualDigest !== row.artifact_digest) {
        return { ok: false, promoted: false, reason: `插件制品目录摘要校验失败（疑遭篡改）：${slug}@${row.version}` }
      }
    } catch (error) {
      return {
        ok: false,
        promoted: false,
        reason: `插件制品目录校验失败：${error instanceof Error ? error.message : String(error)}`,
      }
    }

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

      const promoteProvenance: RayCapabilityProvenance = pluginRow?.provenance_json
        ? JSON.parse(pluginRow.provenance_json) as RayCapabilityProvenance
        : { origin: 'self', verificationDigest: row.verification_digest }
      const wrappedExport = wrapHotplugPluginForCatalog(pluginExport, {
        slug,
        version: row.version,
        origin: promoteProvenance.origin === 'taught' ? 'taught' : 'self',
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
      // Record failed attempt before rolling back live Fiber cleanly.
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
      UPDATE ray_hotplug_revisions SET status = 'observing', provenance_json = ?, updated_at = ? WHERE revision_id = ?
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
        status, provenance_json, previous_provenance_json, precondition_json, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, 'observing', ?, ?, ?, ?)
      ON CONFLICT(slug) DO UPDATE SET
        kind = excluded.kind,
        active_version = excluded.active_version,
        active_artifact_digest = excluded.active_artifact_digest,
        previous_version = excluded.previous_version,
        previous_artifact_digest = excluded.previous_artifact_digest,
        status = 'observing',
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
      summary: `通过隔离 Trial 验证并热加载自创有状态插件 plugin:${slug}@${row.version}（零重启晋升观察期）。`,
      reason: input.reason?.trim() || `Stage 1 与活进程检查均通过（digest=${row.verification_digest.slice(0, 12)}）。`,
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
        rootCause: input.reason?.trim() || 'Stage 1 与活进程观察检查通过',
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

  /** Stage 3: Live Cordis Fiber disposal rollback without Host restart, restoring prior immutable artifact when present. */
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
        const artifactDir = this.localArtifactDirFor(prevRev)
        validateArtifactNodeModules(artifactDir, this.raySelf.rayHome)
        this.ensureArtifactDependenciesMaterialized(artifactDir)
        const entryPath = resolveArtifactEntryPath(artifactDir, prevRev.entry_file)
        const config = JSON.parse(prevRev.config_json) as Record<string, unknown>
        const restoreUrl = `${pathToFileURL(entryPath).href}?restore=${encodeURIComponent(`${prevRev.version}-${randomUUID()}`)}`
        const mod = await import(restoreUrl) as Record<string, unknown>
        const pluginExport = mod.default ?? mod
        assertCordisPluginContract(pluginExport, prevRev.entry_file, mod)
        const beforeRestoreTools = this.snapshotVisibleToolNames()
        const restoreProvenance: RayCapabilityProvenance = pluginRowBefore?.provenance_json
          ? JSON.parse(pluginRowBefore.provenance_json) as RayCapabilityProvenance
          : { origin: 'self', verificationDigest: prevRev.verification_digest ?? '' }
        const wrappedRestoreExport = wrapHotplugPluginForCatalog(pluginExport, {
          slug: input.slug,
          version: prevRev.version,
          origin: restoreProvenance.origin === 'taught' ? 'taught' : 'self',
        })
        const restoredFiber = this.hostCtx.plugin(wrappedRestoreExport as never, effectivePluginConfig(pluginExport, config) as never) as unknown as {
          state: number
          dispose: () => Promise<void>
          inertia?: Promise<void>
        }
        await settleFiber(restoredFiber)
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
        db.prepare(`UPDATE ray_hotplug_revisions SET status = 'active', updated_at = ? WHERE revision_id = ?`).run(now, prevRev.revision_id)
        db.prepare(`
          UPDATE ray_hotplug_plugins
          SET active_version = ?, active_artifact_digest = ?, previous_version = NULL, previous_artifact_digest = NULL,
              provenance_json = ?, previous_provenance_json = NULL, status = 'active', updated_at = ?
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

    if (restoredVersion === undefined) {
      db.prepare(`
        UPDATE ray_hotplug_plugins
        SET active_version = NULL, active_artifact_digest = NULL, previous_version = NULL, previous_artifact_digest = NULL,
            previous_provenance_json = NULL, status = 'rolled_back', updated_at = ?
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
        config: prep.config,
        trialTag: `teach-${randomUUID()}`,
        resolvedDeps: prep.resolvedDeps,
      })
      return {
        ok: trial.ok,
        ...(trial.verificationDigest === undefined ? {} : { verificationDigest: trial.verificationDigest }),
        ...(trial.reason === undefined ? {} : { reason: trial.reason }),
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
            const res = await this.stageAndTrialPlugin({
              slug: args.slug,
              version: args.version,
              kind: args.kind as RayStatefulPluginKind,
              ...(args.entry_file === undefined ? {} : { entryFile: args.entry_file }),
              files: parsedFiles,
              ...(requiredServices === undefined ? {} : { precondition: { requiredServices } }),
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

        const listTool = defineTool({
          name: 'ray_plugin_list',
          description: 'List staged, observing, active, and rolled-back self-authored Ray hot-pluggable plugins.',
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
        for (const def of [stageTrialTool, promoteTool, rollbackTool, listTool]) {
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
