import { createHash, createPublicKey, verify } from 'node:crypto'
import { existsSync, lstatSync, readdirSync, readFileSync, realpathSync } from 'node:fs'
import { join, relative, resolve } from 'node:path'
import {
  assertExactGrowthKeys,
  canonicalGrowthJson,
  exactGrowthDigest,
  growthObjectDigest,
  isGrowthRecord,
} from './canonical.js'
import { isPathInsideRoot } from './ray-home.js'

export const RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL = 'ray-hotplug/acceptance-contract/v1' as const
export const RAY_HOTPLUG_ADMISSION_RECEIPT_PROTOCOL = 'ray-hotplug/admission-receipt/v1' as const
export const RAY_HOTPLUG_AST_GATE_VERSION = 'ray-hotplug-ast-gate/v1' as const

export const RAY_HOTPLUG_HOST_APIS = ['tools', 'subprocess', 'shell', 'rayPluginState'] as const
export type RayHotplugHostApi = (typeof RAY_HOTPLUG_HOST_APIS)[number]
export type RayHotplugStorageMode = 'none' | 'scoped-ray-home'
export type RayHotplugNetworkMode = 'none' | 'inherited-sandbox'
export type RayHotplugPluginKind = 'service' | 'channel' | 'ui' | 'tool'
export type RayHotplugDepSource = 'host-peer' | 'file' | 'host-compat' | 'pnpm-install'

const PROTECTED_CANONICAL_SPINE_KERNEL_IDS = new Set([
  'plugincontrolplane',
  'assistantdelivery',
  'assistantpolicy',
  'assistantverifier',
  'credentialskeychain',
  'assistantisolation',
  'assistantactions',
  'dshrayplugincontrolplane',
  'dshrayassistantdelivery',
  'dshrayassistantpolicy',
  'dshrayassistantverifier',
  'dshraycredentialskeychain',
  'dshrayassistantisolation',
  'dshrayassistantactions',
  'rayhotplug',
  'dshraystatefulhotplug',
  'bodykernel',
])

export const PROTECTED_CANONICAL_HOST_ONLY_SERVICES: ReadonlySet<string> = new Set([
  'credentials',
  'dshcredentials',
  'fs',
  'dshfs',
  'dshfslocal',
  'pluginmanager',
  'dshpluginmanager',
  'loader',
  'settings',
  'sessionpersistence',
  'userapproval',
  'mcpmanager',
  'sandboxpolicy',
  'permissionpresets',
  'workspaceregistry',
  'agents',
])

export const PROTECTED_CORDIS_BUILTIN_SERVICES: ReadonlySet<string> = new Set([
  'events',
  'reflect',
  'registry',
  'fiber',
  'root',
  'runtime',
  'caller',
  'scope',
])

export function canonicalizeHotplugId(raw: string): string {
  return raw.trim().toLowerCase().replaceAll(/[^a-z0-9]/gu, '')
}

export function isProtectedHotplugSpineOrKernelId(raw: string): boolean {
  const trimmed = raw.trim()
  if (trimmed === '') return false
  const lower = trimmed.toLowerCase()
  const canonical = canonicalizeHotplugId(trimmed)
  const slashIdx = trimmed.startsWith('@') ? trimmed.indexOf('/') : -1
  const unscoped = slashIdx > 0 ? trimmed.slice(slashIdx + 1) : trimmed
  const unscopedCanonical = canonicalizeHotplugId(unscoped)
  return PROTECTED_CANONICAL_SPINE_KERNEL_IDS.has(canonical)
    || PROTECTED_CANONICAL_SPINE_KERNEL_IDS.has(unscopedCanonical)
    || canonical.includes('bodykernel')
    || unscopedCanonical.includes('bodykernel')
    || lower.includes('body-kernel')
}

export function isProtectedHotplugHostService(raw: string): boolean {
  if (isProtectedHotplugSpineOrKernelId(raw)) return true
  const trimmed = raw.trim()
  if (trimmed === '') return false
  const canonical = canonicalizeHotplugId(trimmed)
  const slashIdx = trimmed.startsWith('@') ? trimmed.indexOf('/') : -1
  const unscoped = slashIdx > 0 ? trimmed.slice(slashIdx + 1) : trimmed
  const unscopedCanonical = canonicalizeHotplugId(unscoped)
  return PROTECTED_CANONICAL_HOST_ONLY_SERVICES.has(canonical)
    || PROTECTED_CANONICAL_HOST_ONLY_SERVICES.has(unscopedCanonical)
}

export interface RayHotplugDeclaredPermissions {
  readonly requiredServices: readonly string[]
  readonly hostApis: readonly RayHotplugHostApi[]
  readonly storage: RayHotplugStorageMode
  readonly network: RayHotplugNetworkMode
}

export interface RayHotplugResolvedDepRecord {
  readonly name: string
  readonly version: string
  readonly source: RayHotplugDepSource
  readonly pkgDigest: string
}

export interface RayHotplugAcceptanceContract {
  readonly protocol: typeof RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL
  readonly slug: string
  readonly version: string
  readonly kind: RayHotplugPluginKind
  readonly entryFile: string
  readonly requiredServices: readonly string[]
  readonly registeredTools: readonly string[]
  readonly observedServices: readonly string[]
  readonly probeMode: 'stage1-isolated-lifecycle-v1'
  readonly customChecksDigest?: string
}

export interface RayHotplugAdmissionReceiptBody {
  readonly protocol: typeof RAY_HOTPLUG_ADMISSION_RECEIPT_PROTOCOL
  readonly receiptId: string
  readonly authorityId: string
  readonly keyId: string
  readonly keyFingerprint: string
  readonly artifact: Readonly<{
    readonly slug: string
    readonly version: string
    readonly kind: RayHotplugPluginKind
    readonly entryFile: string
    readonly artifactDigest: string
    readonly sourceDigest: string
    readonly astGateVersion: string
    readonly astGateDigest: string
  }>
  readonly dependencies: Readonly<{
    readonly items: readonly RayHotplugResolvedDepRecord[]
    readonly dependenciesDigest: string
  }>
  readonly permissions: Readonly<{
    readonly declared: RayHotplugDeclaredPermissions
    readonly permissionsDigest: string
  }>
  readonly acceptance: Readonly<{
    readonly contractDigest: string
    readonly verifierMode: 'assistant-verifier-ed25519'
    readonly trialObservationDigest: string
    readonly status: 'passed'
  }>
  readonly issuedAt: number
}

export interface RayHotplugAdmissionReceipt extends RayHotplugAdmissionReceiptBody {
  readonly signature: string
}

export interface RayPluginScopedState {
  readonly slug: string
  getText(key: string): string | undefined
  setText(key: string, value: string): void
  getJson<T = unknown>(key: string): T | undefined
  setJson(key: string, value: unknown): void
  delete(key: string): boolean
  list(prefix?: string): readonly string[]
}

const HOST_API_SET = new Set<string>(RAY_HOTPLUG_HOST_APIS)
const PLUGIN_KIND_SET = new Set<string>(['service', 'channel', 'ui', 'tool'])
const DEP_SOURCE_SET = new Set<string>(['host-peer', 'file', 'host-compat', 'pnpm-install'])
const SERVICE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$/u
const SLUG_RE = /^[a-z0-9][a-z0-9._-]{1,62}$/u
const VERSION_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/u
const ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$/u
const BASE64URL_RE = /^[A-Za-z0-9_-]{40,256}$/u

function assertBoundedString(value: unknown, label: string, maxLen = 256): string {
  if (typeof value !== 'string') {
    throw new Error(`hotplug-admission: ${label} must be a string`)
  }
  const trimmed = value.trim()
  if (trimmed === '' || trimmed.includes('\0') || trimmed.length > maxLen) {
    throw new Error(`hotplug-admission: ${label} is invalid`)
  }
  return trimmed
}

export function normalizeDeclaredPermissions(
  input: Partial<RayHotplugDeclaredPermissions> | unknown = {},
  options: Readonly<{ isProtectedId?: (id: string) => boolean }> = {},
): RayHotplugDeclaredPermissions {
  if (input !== undefined && input !== null && !isGrowthRecord(input)) {
    throw new Error('hotplug-admission: declaredPermissions must be a plain object')
  }
  const rec = (input ?? {}) as Record<string, unknown>
  const isProtected = (id: string): boolean =>
    isProtectedHotplugHostService(id) || (options.isProtectedId?.(id) ?? false)

  const rawServices = rec['requiredServices']
  const serviceSet = new Set<string>()
  if (rawServices !== undefined) {
    if (!Array.isArray(rawServices)) {
      throw new Error('hotplug-admission: requiredServices must be an array')
    }
    for (const item of rawServices) {
      const svc = assertBoundedString(item, 'requiredService', 128)
      if (!SERVICE_NAME_RE.test(svc)) {
        throw new Error(`hotplug-admission: invalid requiredService name: ${svc}`)
      }
      if (isProtected(svc) || PROTECTED_CORDIS_BUILTIN_SERVICES.has(svc) || HOST_API_SET.has(svc)) {
        if (isProtected(svc)) {
          throw new Error(`RAY_HOTPLUG_DENIED: protected service ${svc} cannot be requested in requiredServices`)
        }
        if (PROTECTED_CORDIS_BUILTIN_SERVICES.has(svc)) {
          throw new Error(`RAY_HOTPLUG_DENIED: built-in Cordis service ${svc} cannot be requested in requiredServices`)
        }
        // Host API names belong in hostApis, not requiredServices; reject protected or wait:
        // keep Host APIs out of requiredServices or reject if caller confuses them.
        throw new Error(`hotplug-admission: host API ${svc} must be declared in hostApis, not requiredServices`)
      }
      serviceSet.add(svc)
    }
  }

  const rawApis = rec['hostApis']
  const apiSet = new Set<RayHotplugHostApi>()
  if (rawApis !== undefined) {
    if (!Array.isArray(rawApis)) {
      throw new Error('hotplug-admission: hostApis must be an array')
    }
    for (const item of rawApis) {
      if (typeof item !== 'string' || !HOST_API_SET.has(item)) {
        throw new Error(`hotplug-admission: unsupported hostApi: ${String(item)}`)
      }
      apiSet.add(item as RayHotplugHostApi)
    }
  }

  const rawStorage = rec['storage']
  if (rawStorage !== undefined && rawStorage !== 'none' && rawStorage !== 'scoped-ray-home') {
    throw new Error(`hotplug-admission: invalid storage mode: ${String(rawStorage)}`)
  }
  const hasStateApi = apiSet.has('rayPluginState')
  let storage: RayHotplugStorageMode
  if (rawStorage === undefined) {
    storage = hasStateApi ? 'scoped-ray-home' : 'none'
  } else if (rawStorage === 'scoped-ray-home') {
    if (rawApis !== undefined && !hasStateApi) {
      throw new Error('hotplug-admission: storage=scoped-ray-home requires hostApis to include rayPluginState')
    }
    apiSet.add('rayPluginState')
    storage = 'scoped-ray-home'
  } else {
    if (hasStateApi) {
      throw new Error('hotplug-admission: hostApis includes rayPluginState while storage=none')
    }
    storage = 'none'
  }

  const rawNetwork = rec['network']
  if (rawNetwork !== undefined && rawNetwork !== 'none' && rawNetwork !== 'inherited-sandbox') {
    throw new Error(`hotplug-admission: invalid network mode: ${String(rawNetwork)}`)
  }
  const hasExecApi = apiSet.has('subprocess') || apiSet.has('shell')
  let network: RayHotplugNetworkMode
  if (rawNetwork === undefined) {
    network = hasExecApi ? 'inherited-sandbox' : 'none'
  } else if (rawNetwork === 'inherited-sandbox') {
    if (!hasExecApi) {
      throw new Error('hotplug-admission: network=inherited-sandbox requires subprocess or shell hostApi')
    }
    network = 'inherited-sandbox'
  } else {
    if (hasExecApi) {
      throw new Error('hotplug-admission: subprocess/shell hostApi conflicts with network=none')
    }
    network = 'none'
  }

  return Object.freeze({
    requiredServices: Object.freeze([...serviceSet].sort((a, b) => a.localeCompare(b))),
    hostApis: Object.freeze([...apiSet].sort((a, b) => a.localeCompare(b))),
    storage,
    network,
  })
}

export function computeDeclaredPermissionsDigest(declared: RayHotplugDeclaredPermissions): string {
  const normalized = normalizeDeclaredPermissions(declared)
  return growthObjectDigest(normalized)
}

export function normalizeResolvedDepRecord(value: unknown): RayHotplugResolvedDepRecord {
  if (!isGrowthRecord(value)) {
    throw new Error('hotplug-admission: dependency record must be an object')
  }
  assertExactGrowthKeys(value, ['name', 'version', 'source', 'pkgDigest'], 'dependency record')
  const name = assertBoundedString(value['name'], 'dependency name', 214)
  if (isProtectedHotplugSpineOrKernelId(name)) {
    throw new Error(`RAY_HOTPLUG_DENIED: dependency ${name} is protected`)
  }
  const version = assertBoundedString(value['version'], 'dependency version', 128)
  const source = value['source']
  if (typeof source !== 'string' || !DEP_SOURCE_SET.has(source)) {
    throw new Error(`hotplug-admission: invalid dependency source: ${String(source)}`)
  }
  const pkgDigest = exactGrowthDigest(value['pkgDigest'], 'dependency pkgDigest')
  return Object.freeze({
    name,
    version,
    source: source as RayHotplugDepSource,
    pkgDigest,
  })
}

export function sortHotplugDepRecords(
  deps: readonly RayHotplugResolvedDepRecord[],
): readonly RayHotplugResolvedDepRecord[] {
  const normalized = deps.map(normalizeResolvedDepRecord)
  normalized.sort((a, b) =>
    a.name.localeCompare(b.name)
    || a.source.localeCompare(b.source)
    || a.version.localeCompare(b.version)
    || a.pkgDigest.localeCompare(b.pkgDigest))
  return Object.freeze(normalized)
}

export function computeHotplugDependenciesDigest(deps: readonly RayHotplugResolvedDepRecord[]): string {
  return growthObjectDigest(sortHotplugDepRecords(deps))
}

export function normalizeHotplugAcceptanceContract(value: unknown): RayHotplugAcceptanceContract {
  if (!isGrowthRecord(value)) {
    throw new Error('hotplug-admission: acceptanceContract must be an object')
  }
  const expectedKeys = [
    'protocol',
    'slug',
    'version',
    'kind',
    'entryFile',
    'requiredServices',
    'registeredTools',
    'observedServices',
    'probeMode',
    ...(value['customChecksDigest'] === undefined ? [] : ['customChecksDigest']),
  ]
  assertExactGrowthKeys(value, expectedKeys, 'acceptanceContract')
  if (value['protocol'] !== RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL) {
    throw new Error('hotplug-admission: unsupported acceptanceContract protocol')
  }
  const slug = assertBoundedString(value['slug'], 'slug', 64)
  if (!SLUG_RE.test(slug)) throw new Error(`hotplug-admission: invalid slug ${slug}`)
  const version = assertBoundedString(value['version'], 'version', 64)
  if (!VERSION_RE.test(version)) throw new Error(`hotplug-admission: invalid version ${version}`)
  const kind = value['kind']
  if (typeof kind !== 'string' || !PLUGIN_KIND_SET.has(kind)) {
    throw new Error(`hotplug-admission: invalid plugin kind ${String(kind)}`)
  }
  const entryFile = assertBoundedString(value['entryFile'], 'entryFile', 256)
  if (value['probeMode'] !== 'stage1-isolated-lifecycle-v1') {
    throw new Error('hotplug-admission: invalid probeMode')
  }

  const normalizeStrList = (raw: unknown, label: string): readonly string[] => {
    if (!Array.isArray(raw)) throw new Error(`hotplug-admission: ${label} must be an array`)
    const set = new Set<string>()
    for (const item of raw) {
      set.add(assertBoundedString(item, label, 128))
    }
    return Object.freeze([...set].sort((a, b) => a.localeCompare(b)))
  }

  const requiredServices = normalizeStrList(value['requiredServices'], 'requiredServices')
  for (const svc of requiredServices) {
    if (isProtectedHotplugSpineOrKernelId(svc)) {
      throw new Error(`RAY_HOTPLUG_DENIED: protected service ${svc} in acceptanceContract`)
    }
  }
  const registeredTools = normalizeStrList(value['registeredTools'], 'registeredTools')
  const observedServices = normalizeStrList(value['observedServices'], 'observedServices')
  const customChecksDigest = value['customChecksDigest'] === undefined
    ? undefined
    : exactGrowthDigest(value['customChecksDigest'], 'customChecksDigest')

  return Object.freeze({
    protocol: RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
    slug,
    version,
    kind: kind as RayHotplugPluginKind,
    entryFile,
    requiredServices,
    registeredTools,
    observedServices,
    probeMode: 'stage1-isolated-lifecycle-v1',
    ...(customChecksDigest === undefined ? {} : { customChecksDigest }),
  })
}

export function computeHotplugAcceptanceContractDigest(contract: RayHotplugAcceptanceContract): string {
  return growthObjectDigest(normalizeHotplugAcceptanceContract(contract))
}

export function hotplugAdmissionSigningPayload(body: RayHotplugAdmissionReceiptBody): string {
  return canonicalGrowthJson({
    protocol: body.protocol,
    receiptId: body.receiptId,
    authorityId: body.authorityId,
    keyId: body.keyId,
    keyFingerprint: body.keyFingerprint,
    artifact: body.artifact,
    dependencies: body.dependencies,
    permissions: body.permissions,
    acceptance: body.acceptance,
    issuedAt: body.issuedAt,
  })
}

export function validateHotplugAdmissionReceipt(value: unknown): RayHotplugAdmissionReceipt {
  if (!isGrowthRecord(value)) {
    throw new Error('hotplug-admission: receipt must be an object')
  }
  assertExactGrowthKeys(
    value,
    [
      'protocol',
      'receiptId',
      'authorityId',
      'keyId',
      'keyFingerprint',
      'artifact',
      'dependencies',
      'permissions',
      'acceptance',
      'issuedAt',
      'signature',
    ],
    'admissionReceipt',
  )
  if (value['protocol'] !== RAY_HOTPLUG_ADMISSION_RECEIPT_PROTOCOL) {
    throw new Error('hotplug-admission: unsupported admissionReceipt protocol')
  }
  const receiptId = assertBoundedString(value['receiptId'], 'receiptId', 200)
  const authorityId = assertBoundedString(value['authorityId'], 'authorityId', 200)
  const keyId = assertBoundedString(value['keyId'], 'keyId', 200)
  if (!ID_RE.test(receiptId) || !ID_RE.test(authorityId) || !ID_RE.test(keyId)) {
    throw new Error('hotplug-admission: invalid receipt identifier')
  }
  const keyFingerprint = exactGrowthDigest(value['keyFingerprint'], 'keyFingerprint')

  const rawArtifact = value['artifact']
  if (!isGrowthRecord(rawArtifact)) throw new Error('hotplug-admission: receipt.artifact must be an object')
  assertExactGrowthKeys(
    rawArtifact,
    ['slug', 'version', 'kind', 'entryFile', 'artifactDigest', 'sourceDigest', 'astGateVersion', 'astGateDigest'],
    'receipt.artifact',
  )
  const slug = assertBoundedString(rawArtifact['slug'], 'artifact.slug', 64)
  if (!SLUG_RE.test(slug) || isProtectedHotplugSpineOrKernelId(slug)) {
    throw new Error(`hotplug-admission: invalid receipt artifact slug: ${slug}`)
  }
  const version = assertBoundedString(rawArtifact['version'], 'artifact.version', 64)
  if (!VERSION_RE.test(version)) {
    throw new Error(`hotplug-admission: invalid receipt artifact version: ${version}`)
  }
  const kind = rawArtifact['kind']
  if (typeof kind !== 'string' || !PLUGIN_KIND_SET.has(kind)) {
    throw new Error(`hotplug-admission: invalid receipt artifact kind: ${String(kind)}`)
  }
  const entryFile = assertBoundedString(rawArtifact['entryFile'], 'artifact.entryFile', 256)
  const artifactDigest = exactGrowthDigest(rawArtifact['artifactDigest'], 'artifact.artifactDigest')
  const sourceDigest = exactGrowthDigest(rawArtifact['sourceDigest'], 'artifact.sourceDigest')
  const astGateVersion = assertBoundedString(rawArtifact['astGateVersion'], 'artifact.astGateVersion', 64)
  const astGateDigest = exactGrowthDigest(rawArtifact['astGateDigest'], 'artifact.astGateDigest')

  const rawDeps = value['dependencies']
  if (!isGrowthRecord(rawDeps)) throw new Error('hotplug-admission: receipt.dependencies must be an object')
  assertExactGrowthKeys(rawDeps, ['items', 'dependenciesDigest'], 'receipt.dependencies')
  if (!Array.isArray(rawDeps['items'])) throw new Error('hotplug-admission: dependencies.items must be an array')
  const depItems = sortHotplugDepRecords(rawDeps['items'] as unknown as RayHotplugResolvedDepRecord[])
  const dependenciesDigest = exactGrowthDigest(rawDeps['dependenciesDigest'], 'dependencies.dependenciesDigest')
  if (computeHotplugDependenciesDigest(depItems) !== dependenciesDigest) {
    throw new Error('hotplug-admission: receipt dependenciesDigest mismatch')
  }

  const rawPerms = value['permissions']
  if (!isGrowthRecord(rawPerms)) throw new Error('hotplug-admission: receipt.permissions must be an object')
  assertExactGrowthKeys(rawPerms, ['declared', 'permissionsDigest'], 'receipt.permissions')
  const declared = normalizeDeclaredPermissions(rawPerms['declared'])
  const permissionsDigest = exactGrowthDigest(rawPerms['permissionsDigest'], 'permissions.permissionsDigest')
  if (computeDeclaredPermissionsDigest(declared) !== permissionsDigest) {
    throw new Error('hotplug-admission: receipt permissionsDigest mismatch')
  }

  const rawAcc = value['acceptance']
  if (!isGrowthRecord(rawAcc)) throw new Error('hotplug-admission: receipt.acceptance must be an object')
  assertExactGrowthKeys(
    rawAcc,
    ['contractDigest', 'verifierMode', 'trialObservationDigest', 'status'],
    'receipt.acceptance',
  )
  const contractDigest = exactGrowthDigest(rawAcc['contractDigest'], 'acceptance.contractDigest')
  if (rawAcc['verifierMode'] !== 'assistant-verifier-ed25519') {
    throw new Error('hotplug-admission: unsupported verifierMode')
  }
  const trialObservationDigest = exactGrowthDigest(rawAcc['trialObservationDigest'], 'acceptance.trialObservationDigest')
  if (rawAcc['status'] !== 'passed') {
    throw new Error('hotplug-admission: acceptance status must be passed')
  }

  const issuedAt = value['issuedAt']
  if (typeof issuedAt !== 'number' || !Number.isSafeInteger(issuedAt) || issuedAt <= 0) {
    throw new Error('hotplug-admission: issuedAt must be a positive safe integer')
  }

  const signature = value['signature']
  if (typeof signature !== 'string' || !BASE64URL_RE.test(signature)) {
    throw new Error('hotplug-admission: invalid Ed25519 signature encoding')
  }

  return Object.freeze({
    protocol: RAY_HOTPLUG_ADMISSION_RECEIPT_PROTOCOL,
    receiptId,
    authorityId,
    keyId,
    keyFingerprint,
    artifact: Object.freeze({
      slug,
      version,
      kind: kind as RayHotplugPluginKind,
      entryFile,
      artifactDigest,
      sourceDigest,
      astGateVersion,
      astGateDigest,
    }),
    dependencies: Object.freeze({
      items: depItems,
      dependenciesDigest,
    }),
    permissions: Object.freeze({
      declared,
      permissionsDigest,
    }),
    acceptance: Object.freeze({
      contractDigest,
      verifierMode: 'assistant-verifier-ed25519',
      trialObservationDigest,
      status: 'passed',
    }),
    issuedAt,
    signature,
  })
}

export function publicKeyFingerprintSha256(publicKeyPem: string): string {
  const pubKey = createPublicKey(publicKeyPem)
  const spkiDer = pubKey.export({ type: 'spki', format: 'der' })
  return createHash('sha256').update(spkiDer).digest('hex')
}

export function verifyHotplugAdmissionReceipt(
  rawReceipt: unknown,
  expectedPublicKeyPem: string,
): { ok: true; receipt: RayHotplugAdmissionReceipt } | { ok: false; reason: string } {
  let receipt: RayHotplugAdmissionReceipt
  try {
    receipt = validateHotplugAdmissionReceipt(rawReceipt)
  } catch (error) {
    return { ok: false, reason: error instanceof Error ? error.message : String(error) }
  }

  try {
    const expectedFingerprint = publicKeyFingerprintSha256(expectedPublicKeyPem)
    if (receipt.keyFingerprint !== expectedFingerprint) {
      return { ok: false, reason: 'admission-receipt-signature-invalid: keyFingerprint mismatch' }
    }
    const payload = Buffer.from(hotplugAdmissionSigningPayload(receipt), 'utf8')
    const sigBytes = Buffer.from(receipt.signature, 'base64url')
    const verified = verify(null, payload, expectedPublicKeyPem, sigBytes)
    if (!verified) {
      return { ok: false, reason: 'admission-receipt-signature-invalid: Ed25519 verification failed' }
    }
    return { ok: true, receipt }
  } catch (error) {
    return {
      ok: false,
      reason: `admission-receipt-signature-invalid: ${error instanceof Error ? error.message : String(error)}`,
    }
  }
}

function sha256Utf8(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

export function computeHotplugDirectoryFilesDigest(
  dirPath: string,
  options: Readonly<{ skipRootNodeModules?: boolean; skipAllNodeModules?: boolean }> = { skipRootNodeModules: true },
): string {
  if (!existsSync(dirPath)) {
    throw new Error(`hotplug-admission: missing artifact directory ${dirPath}`)
  }
  const rootStat = lstatSync(dirPath)
  if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
    throw new Error(`hotplug-admission: unsafe artifact directory ${dirPath}`)
  }
  const parts: Array<{ path: string; sha256: string }> = []
  const walk = (currentDir: string, isRoot: boolean): void => {
    const entries = readdirSync(currentDir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      if (entry.name.startsWith('.tmp.')) continue
      if (options.skipRootNodeModules && isRoot && entry.name === 'node_modules') continue
      if (options.skipAllNodeModules && entry.name === 'node_modules') continue
      const full = join(currentDir, entry.name)
      const rel = relative(dirPath, full).replaceAll('\\', '/')
      const stat = lstatSync(full)
      if (stat.isSymbolicLink()) {
        throw new Error(`hotplug-admission: unsafe symlink in artifact directory ${rel}`)
      }
      if (stat.isDirectory()) {
        walk(full, false)
      } else if (stat.isFile()) {
        parts.push({ path: rel, sha256: sha256Utf8(readFileSync(full, 'utf8')) })
      } else {
        throw new Error(`hotplug-admission: unsafe file entry ${rel}`)
      }
    }
  }
  walk(dirPath, true)
  parts.sort((a, b) => a.path.localeCompare(b.path))
  return sha256Utf8(canonicalGrowthJson(parts))
}

const HOST_PEER_SEED_SET = new Set([
  '@deepseek-ai/cordis',
  '@deepseek-ai/schemastery',
  '@deepseek-ai/dsh-tools',
  '@deepseek-ai/dsh-scope',
  '@deepseek-ai/dsh-llm',
  '@deepseek-ai/dsh-session',
  '@deepseek-ai/dsh-user-approval',
  '@deepseek-ai/dsh-subprocess',
  '@deepseek-ai/dsh-shell',
  '@dsh-ray/assistant-growth-contract',
])

export function collectHotplugArtifactDependencies(
  artifactDir: string,
  rayHome: string,
): readonly RayHotplugResolvedDepRecord[] {
  const nmDir = join(artifactDir, 'node_modules')
  if (!existsSync(nmDir)) {
    return Object.freeze([])
  }
  const nmStat = lstatSync(nmDir)
  if (nmStat.isSymbolicLink() || !nmStat.isDirectory()) {
    throw new Error('hotplug-admission: unsafe artifact node_modules')
  }

  let declaredDeps: Record<string, unknown> = {}
  const pkgPath = join(artifactDir, 'package.json')
  if (existsSync(pkgPath)) {
    const pkgStat = lstatSync(pkgPath)
    if (pkgStat.isSymbolicLink() || !pkgStat.isFile()) {
      throw new Error('hotplug-admission: unsafe artifact package.json')
    }
    const parsed = JSON.parse(readFileSync(pkgPath, 'utf8')) as { dependencies?: unknown }
    if (parsed.dependencies !== null && typeof parsed.dependencies === 'object' && !Array.isArray(parsed.dependencies)) {
      declaredDeps = parsed.dependencies as Record<string, unknown>
    }
  }

  const depsCacheRoot = resolve(rayHome, 'plugins', '.deps-cache')
  const records: RayHotplugResolvedDepRecord[] = []

  const inspectPkgEntry = (pkgName: string, entryPath: string): void => {
    if (isProtectedHotplugSpineOrKernelId(pkgName)) {
      throw new Error(`RAY_HOTPLUG_DENIED: protected dependency ${pkgName} in artifact node_modules`)
    }
    let realDir: string
    try {
      realDir = realpathSync(entryPath)
    } catch {
      throw new Error(`hotplug-admission: broken dependency target for ${pkgName}`)
    }
    const depPkgPath = join(realDir, 'package.json')
    if (!existsSync(depPkgPath)) {
      throw new Error(`hotplug-admission: dependency ${pkgName} missing package.json`)
    }
    const depMeta = JSON.parse(readFileSync(depPkgPath, 'utf8')) as { name?: unknown; version?: unknown }
    if (typeof depMeta.name === 'string' && isProtectedHotplugSpineOrKernelId(depMeta.name)) {
      throw new Error(`RAY_HOTPLUG_DENIED: protected dependency package ${depMeta.name}`)
    }
    const version = typeof depMeta.version === 'string' && depMeta.version.trim() !== ''
      ? depMeta.version.trim()
      : '0.0.0'
    const declaredSpec = typeof declaredDeps[pkgName] === 'string' ? declaredDeps[pkgName].trim() : ''
    let source: RayHotplugDepSource
    if (declaredSpec.startsWith('file:')) {
      source = 'file'
    } else if (isPathInsideRoot(depsCacheRoot, realDir)) {
      source = 'pnpm-install'
    } else if (HOST_PEER_SEED_SET.has(pkgName)) {
      source = 'host-peer'
    } else {
      source = 'host-compat'
    }
    const pkgDigest = source === 'file' || source === 'pnpm-install'
      ? computeHotplugDirectoryFilesDigest(realDir, { skipAllNodeModules: true })
      : createHash('sha256').update(readFileSync(depPkgPath, 'utf8'), 'utf8').digest('hex')
    records.push(Object.freeze({
      name: typeof depMeta.name === 'string' && depMeta.name.trim() !== '' ? depMeta.name.trim() : pkgName,
      version,
      source,
      pkgDigest,
    }))
  }

  for (const entry of readdirSync(nmDir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
    if (entry.name.startsWith('.')) continue
    const full = join(nmDir, entry.name)
    if (entry.name.startsWith('@')) {
      const scopeStat = lstatSync(full)
      if (scopeStat.isSymbolicLink() || !scopeStat.isDirectory()) {
        throw new Error(`hotplug-admission: unsafe scope directory ${entry.name}`)
      }
      for (const child of readdirSync(full, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
        if (child.name.startsWith('.')) continue
        inspectPkgEntry(`${entry.name}/${child.name}`, join(full, child.name))
      }
    } else {
      inspectPkgEntry(entry.name, full)
    }
  }

  return sortHotplugDepRecords(records)
}

