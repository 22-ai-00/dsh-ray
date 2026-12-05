import {
  ensureSandboxCacheDirs,
  resolveSandboxCacheDirs,
  resolveUnifiedDenyPaths,
  runIsolatedSubprocessSync,
} from '@dsh-ray/assistant-isolation'
import { createHash } from 'node:crypto'
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  symlinkSync,
} from 'node:fs'
import { createRequire } from 'node:module'
import { basename, dirname, isAbsolute, join, posix, relative, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import type * as TsNamespace from 'typescript'
import {
  classifyBuiltinModuleSpecifier,
  inspectHotplugAstSafetyWithTs,
  isPathInsideRoot,
  isProtectedHotplugSpineOrKernelId,
  RAY_HOTPLUG_AST_GATE_VERSION,
  TIER_A_SAFE_PURE_BUILTINS,
  validateHotplugModuleSpecifier,
  type RayHotplugAstInspectionResult,
  type RayHotplugDeclaredPermissions,
  type RayHotplugHostApi,
} from '@dsh-ray/assistant-growth-contract'

export interface ResolvedPluginDep {
  readonly name: string
  readonly pkgDir: string
  readonly version: string
  readonly source: 'host-peer' | 'file' | 'host-compat' | 'pnpm-install'
}

export interface CompiledPluginOutput {
  readonly compiledFiles: Map<string, string>
  readonly compiledEntryFile: string
  readonly resolvedDeps: Map<string, ResolvedPluginDep>
  readonly astGateVersion: string
  readonly astGateDigest: string
  readonly observedHostApis: readonly RayHotplugHostApi[]
}

export interface HotplugPluginSourceFile {
  readonly path: string
  readonly content: string
}

const COMPILER_REQUIRE = createRequire(import.meta.url)
const TS_EXT_RE = /\.(?:ts|tsx|mts|cts)$/iu
const NON_RUNTIME_TEST_FILE_RE = /(?:^|\/)(?:tests?|__tests__)\/|(?:\.|\/)(?:spec|test)\.(?:[cm]?ts|tsx|[cm]?js|jsx)$/iu
const UNSAFE_DEP_SPEC_RE = /^(?:https?:|git\+|git:|github:|gitlab:|bitbucket:|workspace:)/iu
const VALID_PKG_NAME_RE = /^(?:@[a-z0-9-~][a-z0-9-._~]*\/)?[a-z0-9-~][a-z0-9-._~]*$/u

const PROTECTED_DEP_NAMES = new Set([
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

const SPINE_KERNEL_CREDENTIAL_CANONICAL_SET = new Set([
  ...PROTECTED_DEP_NAMES,
  'bodykernel',
].map(s => s.trim().toLowerCase().replaceAll(/[^a-z0-9]/g, '')))

export function canonicalizeProtectedId(raw: string): string {
  return raw.trim().toLowerCase().replaceAll(/[^a-z0-9]/g, '')
}

export function isProtectedSpineOrKernelId(raw: string): boolean {
  if (isProtectedHotplugSpineOrKernelId(raw)) return true
  const trimmed = raw.trim()
  if (trimmed === '') return false
  const lower = trimmed.toLowerCase()
  const canonical = canonicalizeProtectedId(trimmed)
  const slashIdx = trimmed.startsWith('@') ? trimmed.indexOf('/') : -1
  const unscoped = slashIdx > 0 ? trimmed.slice(slashIdx + 1) : trimmed
  const unscopedCanonical = canonicalizeProtectedId(unscoped)
  return SPINE_KERNEL_CREDENTIAL_CANONICAL_SET.has(canonical)
    || SPINE_KERNEL_CREDENTIAL_CANONICAL_SET.has(unscopedCanonical)
    || canonical.includes('bodykernel')
    || unscopedCanonical.includes('bodykernel')
    || lower.includes('body-kernel')
}

const HOST_PEER_SEED_NAMES = [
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
]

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

export function toCompiledEntryFile(entryFile: string): string {
  if (/\.mts$/iu.test(entryFile)) return entryFile.replace(/\.mts$/iu, '.mjs')
  if (/\.cts$/iu.test(entryFile)) return entryFile.replace(/\.cts$/iu, '.cjs')
  if (/\.(?:ts|tsx)$/iu.test(entryFile)) return entryFile.replace(/\.(?:ts|tsx)$/iu, '.js')
  return entryFile
}

export function toSourceEntryFileCandidates(entryFile: string): string[] {
  const candidates = [entryFile]
  if (/\.mjs$/iu.test(entryFile)) candidates.push(entryFile.replace(/\.mjs$/iu, '.mts'))
  if (/\.cjs$/iu.test(entryFile)) candidates.push(entryFile.replace(/\.cjs$/iu, '.cts'))
  if (/\.js$/iu.test(entryFile)) {
    candidates.push(entryFile.replace(/\.js$/iu, '.ts'))
    candidates.push(entryFile.replace(/\.js$/iu, '.tsx'))
  }
  return candidates
}

export function resolveStageEntryFile(
  files: readonly HotplugPluginSourceFile[],
  explicitEntryFile?: string,
): string {
  if (explicitEntryFile !== undefined && explicitEntryFile.trim() !== '') {
    return explicitEntryFile.replaceAll('\\', '/').replace(/^\.\//u, '').trim()
  }
  const pkgFile = files.find(f => f.path === 'package.json')
  let pkgMain: string | undefined
  if (pkgFile !== undefined) {
    try {
      const parsed = JSON.parse(pkgFile.content) as { main?: unknown }
      if (typeof parsed.main === 'string' && parsed.main.trim() !== '') {
        pkgMain = parsed.main.replaceAll('\\', '/').replace(/^\.\//u, '').trim()
      }
    } catch {
      // Ignore malformed package.json here; handled later.
    }
  }
  const preferred = [
    ...(pkgMain ? [pkgMain] : []),
    'index.mjs',
    'index.ts',
    'index.js',
    'index.mts',
  ]
  for (const candidate of preferred) {
    if (files.some(f => f.path === candidate)) return candidate
  }
  return pkgMain ?? 'index.mjs'
}

interface ParsedSemver {
  readonly major: number
  readonly minor: number
  readonly patch: number
  readonly pre: readonly (string | number)[]
}

function parseSemverStrict(raw: string): ParsedSemver | undefined {
  const clean = raw.trim().replace(/^v/iu, '').split('+')[0] ?? ''
  const match = /^(\d+)(?:\.(\d+))?(?:\.(\d+))?(?:-([0-9A-Za-z.-]+))?$/u.exec(clean)
  if (!match) return undefined
  return {
    major: Number(match[1]),
    minor: match[2] === undefined ? 0 : Number(match[2]),
    patch: match[3] === undefined ? 0 : Number(match[3]),
    pre: match[4]
      ? match[4].split('.').map(part => (/^\d+$/u.test(part) ? Number(part) : part))
      : [],
  }
}

function compareSemver(a: ParsedSemver, b: ParsedSemver): number {
  if (a.major !== b.major) return a.major - b.major
  if (a.minor !== b.minor) return a.minor - b.minor
  if (a.patch !== b.patch) return a.patch - b.patch
  if (a.pre.length === 0 && b.pre.length === 0) return 0
  if (a.pre.length === 0) return 1
  if (b.pre.length === 0) return -1
  const len = Math.max(a.pre.length, b.pre.length)
  for (let i = 0; i < len; i += 1) {
    const ai = a.pre[i]
    const bi = b.pre[i]
    if (ai === undefined) return -1
    if (bi === undefined) return 1
    if (typeof ai === 'number' && typeof bi === 'number') {
      if (ai !== bi) return ai - bi
    } else if (typeof ai === 'number') {
      return -1
    } else if (typeof bi === 'number') {
      return 1
    } else {
      const cmp = ai.localeCompare(bi)
      if (cmp !== 0) return cmp
    }
  }
  return 0
}

function parsePartialTuple(raw: string): { parts: number[]; pre: readonly (string | number)[] } | undefined {
  const clean = raw.trim().replace(/^v/iu, '').split('+')[0] ?? ''
  const [core, preRaw] = clean.split('-', 2)
  if (!core) return undefined
  const segs = core.split('.')
  if (segs.length === 0 || segs.length > 3) return undefined
  const parts: number[] = []
  for (const s of segs) {
    if (s === '*' || s === 'x' || s === 'X') break
    if (!/^\d+$/u.test(s)) return undefined
    parts.push(Number(s))
  }
  const pre = preRaw ? preRaw.split('.').map(part => (/^\d+$/u.test(part) ? Number(part) : part)) : []
  return { parts, pre }
}

function matchSingleComparator(version: ParsedSemver, token: string): boolean {
  const trimmed = token.trim()
  if (trimmed === '' || trimmed === '*' || trimmed === 'x' || trimmed === 'X' || trimmed === 'latest') {
    return true
  }
  if (trimmed.startsWith('^')) {
    const parsed = parsePartialTuple(trimmed.slice(1))
    if (!parsed || parsed.parts.length === 0) return false
    const [maj = 0, min = 0, pat = 0] = parsed.parts
    const lower: ParsedSemver = { major: maj, minor: min, patch: pat, pre: parsed.pre }
    let upper: ParsedSemver
    if (maj > 0) upper = { major: maj + 1, minor: 0, patch: 0, pre: [] }
    else if (min > 0 || parsed.parts.length === 1) {
      upper = parsed.parts.length === 1
        ? { major: 1, minor: 0, patch: 0, pre: [] }
        : { major: 0, minor: min + 1, patch: 0, pre: [] }
    } else {
      upper = parsed.parts.length === 2
        ? { major: 0, minor: 1, patch: 0, pre: [] }
        : { major: 0, minor: 0, patch: pat + 1, pre: [] }
    }
    return compareSemver(version, lower) >= 0 && compareSemver(version, upper) < 0
  }
  if (trimmed.startsWith('~')) {
    const parsed = parsePartialTuple(trimmed.slice(1))
    if (!parsed || parsed.parts.length === 0) return false
    const [maj = 0, min = 0, pat = 0] = parsed.parts
    const lower: ParsedSemver = { major: maj, minor: min, patch: pat, pre: parsed.pre }
    const upper: ParsedSemver = parsed.parts.length === 1
      ? { major: maj + 1, minor: 0, patch: 0, pre: [] }
      : { major: maj, minor: min + 1, patch: 0, pre: [] }
    return compareSemver(version, lower) >= 0 && compareSemver(version, upper) < 0
  }
  const opMatch = /^(>=|<=|>|<|=)?\s*(.+)$/u.exec(trimmed)
  if (!opMatch) return false
  const op = opMatch[1] ?? '='
  const parsed = parsePartialTuple(opMatch[2]!)
  if (!parsed) return false
  if (parsed.parts.length === 0) return true
  const [maj = 0, min = 0, pat = 0] = parsed.parts
  if (op === '=' && parsed.parts.length < 3) {
    const lower: ParsedSemver = { major: maj, minor: min, patch: pat, pre: [] }
    const upper: ParsedSemver = parsed.parts.length === 1
      ? { major: maj + 1, minor: 0, patch: 0, pre: [] }
      : { major: maj, minor: min + 1, patch: 0, pre: [] }
    return compareSemver(version, lower) >= 0 && compareSemver(version, upper) < 0
  }
  const target: ParsedSemver = { major: maj, minor: min, patch: pat, pre: parsed.pre }
  const cmp = compareSemver(version, target)
  if (op === '>=') return cmp >= 0
  if (op === '<=') return cmp <= 0
  if (op === '>') return cmp > 0
  if (op === '<') return cmp < 0
  return cmp === 0
}

export function satisfiesSemver(versionStr: string, rangeStr: string): boolean {
  const version = parseSemverStrict(versionStr)
  if (!version) return false
  const orClauses = rangeStr.split('||').map(s => s.trim()).filter(Boolean)
  if (orClauses.length === 0) return true
  return orClauses.some((clause) => {
    const hyphenMatch = /^(\S+)\s+-\s+(\S+)$/u.exec(clause)
    if (hyphenMatch) {
      return matchSingleComparator(version, `>=${hyphenMatch[1]}`)
        && matchSingleComparator(version, `<=${hyphenMatch[2]}`)
    }
    const tokens = clause
      .replaceAll(/([<>]=?|=|~|\^)\s+/gu, '$1')
      .split(/\s+/u)
      .filter(Boolean)
    return tokens.every(tok => matchSingleComparator(version, tok))
  })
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

const PROTECTED_RAY_HOME_SUBDIRS = [
  'kernel',
  'energy',
  'self',
  'state',
  'life-stream',
  'episodes',
  'ideas',
  'reflections',
] as const

function isProtectedPath(candidatePath: string, rayHome: string): boolean {
  const canonRayHome = resolveRealPathAllowMissingLeaf(rayHome)
  const canonical = resolveRealPathAllowMissingLeaf(candidatePath)
  for (const sub of PROTECTED_RAY_HOME_SUBDIRS) {
    const root = join(canonRayHome, sub)
    if (canonical === root || isPathInsideRoot(root, canonical)) return true
  }
  const norm = canonical.replaceAll('\\', '/')
  if (/\/credentials(?:-keychain)?(?:\/|$)/iu.test(norm)) return true
  return false
}

function readPackageMeta(pkgDir: string): { name?: string; version?: string; raw: Record<string, unknown> } | undefined {
  const pkgJsonPath = join(pkgDir, 'package.json')
  if (!existsSync(pkgJsonPath)) return undefined
  try {
    const raw = JSON.parse(readFileSync(pkgJsonPath, 'utf8')) as Record<string, unknown>
    return {
      ...(typeof raw.name === 'string' ? { name: raw.name } : {}),
      ...(typeof raw.version === 'string' ? { version: raw.version } : {}),
      raw,
    }
  } catch {
    return undefined
  }
}

function collectAncestorNodeModules(): string[] {
  const roots = [dirname(fileURLToPath(import.meta.url)), process.cwd()]
  const dirs: string[] = []
  const seen = new Set<string>()
  for (const start of roots) {
    let cur = resolve(start)
    for (;;) {
      const nm = join(cur, 'node_modules')
      if (!seen.has(nm) && existsSync(nm)) {
        seen.add(nm)
        dirs.push(nm)
      }
      const parent = dirname(cur)
      if (parent === cur) break
      cur = parent
    }
  }
  return dirs
}

function discoverPackageDirViaRequire(pkgName: string, ancestorNms?: readonly string[]): string | undefined {
  try {
    const resolvedPkgJson = COMPILER_REQUIRE.resolve(`${pkgName}/package.json`)
    return realpathSync(dirname(resolvedPkgJson))
  } catch {
    for (const nm of ancestorNms ?? collectAncestorNodeModules()) {
      const candidate = join(nm, pkgName)
      if (existsSync(join(candidate, 'package.json'))) {
        return realpathSync(candidate)
      }
    }
    return undefined
  }
}

export function discoverHostPackages(rayHome: string): Map<string, ResolvedPluginDep> {
  const found = new Map<string, ResolvedPluginDep>()
  const ancestorNms = collectAncestorNodeModules()
  const canonRayHome = resolveRealPathAllowMissingLeaf(rayHome)

  const record = (pkgName: string, pkgDir: string) => {
    if (found.has(pkgName)) return
    if (isProtectedSpineOrKernelId(pkgName)) return
    let realPkgDir: string
    try {
      realPkgDir = realpathSync(pkgDir)
    } catch {
      return
    }
    if (isProtectedPath(realPkgDir, canonRayHome)) return
    const meta = readPackageMeta(realPkgDir)
    if (!meta) return
    if (typeof meta.name === 'string' && isProtectedSpineOrKernelId(meta.name)) return
    found.set(pkgName, {
      name: meta.name ?? pkgName,
      pkgDir: realPkgDir,
      version: meta.version ?? '0.0.0',
      source: 'host-peer',
    })
  }

  for (const seed of HOST_PEER_SEED_NAMES) {
    const dir = discoverPackageDirViaRequire(seed, ancestorNms)
    if (dir) record(seed, dir)
  }

  for (const nm of ancestorNms) {
    for (const scope of ['@deepseek-ai', '@dsh-ray']) {
      const scopeDir = join(nm, scope)
      if (!existsSync(scopeDir)) continue
      try {
        for (const entry of readdirSync(scopeDir, { withFileTypes: true })) {
          const pkgName = `${scope}/${entry.name}`
          if (isProtectedSpineOrKernelId(pkgName)) continue
          const pkgDir = join(scopeDir, entry.name)
          if (existsSync(join(pkgDir, 'package.json'))) {
            record(pkgName, pkgDir)
          }
        }
      } catch {
        // Ignore unreadable node_modules scope dir.
      }
    }
  }

  return found
}

function resolvePnpmCommand(): { command: string; prefixArgs: readonly string[]; extraRoPaths: readonly string[] } {
  const pathEntries = (process.env['PATH'] ?? '/usr/local/bin:/usr/bin:/bin').split(':').filter(Boolean)
  const candidates = [
    ...pathEntries.map(dir => join(dir, process.platform === 'win32' ? 'pnpm.cmd' : 'pnpm')),
    join(dirname(process.execPath), process.platform === 'win32' ? 'pnpm.cmd' : 'pnpm'),
  ]
  for (const candidate of candidates) {
    if (!existsSync(candidate)) continue
    let resolved = candidate
    try { resolved = realpathSync(candidate) } catch { /* keep candidate */ }
    const roSet = new Set<string>([dirname(candidate), dirname(resolved)])
    const parent = dirname(resolved)
    if (posix.basename(parent) === 'bin' || posix.basename(parent) === '.bin') {
      roSet.add(dirname(parent))
    }
    if (resolved.endsWith('.js') || resolved.endsWith('.cjs') || resolved.endsWith('.mjs')) {
      return { command: process.execPath, prefixArgs: [resolved], extraRoPaths: [...roSet] }
    }
    return { command: candidate, prefixArgs: [], extraRoPaths: [...roSet] }
  }
  return { command: process.platform === 'win32' ? 'pnpm.cmd' : 'pnpm', prefixArgs: [], extraRoPaths: [] }
}

function runIsolatedPnpmInstall(
  args: readonly string[],
  cacheDir: string,
  rayHome: string,
  network: 'none' | 'outbound-https',
  timeoutMs: number,
): void {
  const sandboxCacheDirs = resolveSandboxCacheDirs(rayHome)
  ensureSandboxCacheDirs(sandboxCacheDirs)
  const writablePaths = [cacheDir, sandboxCacheDirs.tmpDir, sandboxCacheDirs.cacheRoot]
  const { denyPaths, readOnlyInstallPaths } = resolveUnifiedDenyPaths({
    rayHome,
    writableRoots: writablePaths,
  })
  const pnpmCmd = resolvePnpmCommand()
  const readOnlyPaths = [...new Set([...readOnlyInstallPaths, ...pnpmCmd.extraRoPaths])]
  const isolatedEnv: Record<string, string> = {
    PATH: process.env['PATH'] ?? '/usr/local/bin:/usr/bin:/bin',
    CI: 'true',
    npm_config_cache: sandboxCacheDirs.npmCache,
    npm_config_store_dir: sandboxCacheDirs.npmCache,
    npm_config_userconfig: sandboxCacheDirs.npmUserConfig,
    PNPM_HOME: sandboxCacheDirs.pnpmHome,
    pnpm_config_store_dir: sandboxCacheDirs.pnpmStore,
    pnpm_config_cache_dir: sandboxCacheDirs.pnpmCache,
    pnpm_config_state_dir: sandboxCacheDirs.pnpmState,
    pnpm_config_manage_package_manager_versions: 'false',
    XDG_CACHE_HOME: sandboxCacheDirs.xdgCache,
    XDG_CONFIG_HOME: sandboxCacheDirs.xdgConfig,
    XDG_DATA_HOME: sandboxCacheDirs.xdgData,
    XDG_STATE_HOME: sandboxCacheDirs.xdgState,
  }
  const result = runIsolatedSubprocessSync({
    command: pnpmCmd.command,
    args: [...pnpmCmd.prefixArgs, ...args],
    cwd: cacheDir,
    env: isolatedEnv,
    extraAllowedEnvKeys: Object.keys(isolatedEnv).filter(k => k !== 'PATH'),
    network,
    readOnlyPaths,
    writablePaths,
    denyPaths,
    requireDenyPaths: true,
    allowOwnedSharedCwd: true,
    timeoutMs,
  })
  if (!result.sandboxed || result.status !== 'succeeded' || result.exitCode !== 0) {
    const detail = result.stderr.trim() || result.reason || `exit=${String(result.exitCode)}`
    throw new Error(detail)
  }
}

export function resolvePluginDependencies(
  pkgJson: Readonly<Record<string, unknown>>,
  rayHome: string,
  options: Readonly<{ sourceDir?: string }> = {},
): Map<string, ResolvedPluginDep> {
  const hostPeers = discoverHostPackages(rayHome)
  const resolved = new Map<string, ResolvedPluginDep>(hostPeers)
  const rawDeps = (pkgJson.dependencies !== null && typeof pkgJson.dependencies === 'object' && !Array.isArray(pkgJson.dependencies))
    ? pkgJson.dependencies as Record<string, unknown>
    : {}
  const rawPeers = (pkgJson.peerDependencies !== null && typeof pkgJson.peerDependencies === 'object' && !Array.isArray(pkgJson.peerDependencies))
    ? pkgJson.peerDependencies as Record<string, unknown>
    : {}
  const rawPeerMeta = (pkgJson.peerDependenciesMeta !== null && typeof pkgJson.peerDependenciesMeta === 'object' && !Array.isArray(pkgJson.peerDependenciesMeta))
    ? pkgJson.peerDependenciesMeta as Record<string, { optional?: unknown } | undefined>
    : {}

  const pnpmNeeded: Record<string, string> = {}

  for (const [depName, rawSpecVal] of Object.entries(rawDeps)) {
    if (isProtectedSpineOrKernelId(depName)) {
      throw new Error(`RAY_HOTPLUG_DENIED: 禁止依赖受保护脊髓/内核/凭据包 ${depName}`)
    }
    if (!VALID_PKG_NAME_RE.test(depName)) {
      throw new Error(`非法依赖包名：${depName}`)
    }
    if (typeof rawSpecVal !== 'string' || rawSpecVal.trim() === '') {
      throw new Error(`依赖 ${depName} 的版本声明无效`)
    }
    const rawSpec = rawSpecVal.trim()
    if (UNSAFE_DEP_SPEC_RE.test(rawSpec)) {
      throw new Error(`依赖 ${depName} 使用了不受信任的远程/工作区协议声明：${rawSpec}`)
    }

    if (rawSpec.startsWith('file:')) {
      const targetSpec = rawSpec.slice('file:'.length).trim()
      if (!targetSpec) {
        throw new Error(`依赖 ${depName} 的 file: 路径不能为空`)
      }
      let targetDir: string
      if (isAbsolute(targetSpec)) {
        targetDir = resolve(targetSpec)
      } else if (options.sourceDir !== undefined) {
        targetDir = resolve(options.sourceDir, targetSpec)
        if (!isPathInsideRoot(options.sourceDir, targetDir)) {
          throw new Error(`依赖 ${depName} 的相对 file: 路径越界：${rawSpec}`)
        }
      } else {
        throw new Error(`依赖 ${depName} 的 file: 路径必须为绝对路径：${rawSpec}`)
      }
      if (!existsSync(join(targetDir, 'package.json'))) {
        throw new Error(`依赖 ${depName} 目标目录缺少 package.json：${targetDir}`)
      }
      const canonicalDir = realpathSync(targetDir)
      if (isProtectedPath(canonicalDir, rayHome)) {
        throw new Error(`RAY_KERNEL_WRITE_DENIED: 依赖 ${depName} 指向受保护内核或凭据目录`)
      }
      const meta = readPackageMeta(canonicalDir)
      if (!meta) {
        throw new Error(`依赖 ${depName} package.json 解析失败：${canonicalDir}`)
      }
      if (typeof meta.name === 'string' && isProtectedSpineOrKernelId(meta.name)) {
        throw new Error(`RAY_HOTPLUG_DENIED: 禁止通过 file: 依赖加载受保护脊髓/内核/凭据包 ${meta.name}`)
      }
      resolved.set(depName, {
        name: depName,
        pkgDir: canonicalDir,
        version: meta.version ?? '0.0.0',
        source: 'file',
      })
      continue
    }

    const existingHost = resolved.get(depName)
    if (existingHost !== undefined && satisfiesSemver(existingHost.version, rawSpec)) {
      resolved.set(depName, { ...existingHost, source: 'host-compat' })
      continue
    }

    const hostCompatDir = discoverPackageDirViaRequire(depName)
    if (hostCompatDir !== undefined && !isProtectedPath(hostCompatDir, rayHome)) {
      const meta = readPackageMeta(hostCompatDir)
      if (typeof meta?.name === 'string' && isProtectedSpineOrKernelId(meta.name)) {
        throw new Error(`RAY_HOTPLUG_DENIED: 禁止依赖受保护脊髓/内核/凭据包 ${meta.name}`)
      }
      if (meta?.version && satisfiesSemver(meta.version, rawSpec)) {
        resolved.set(depName, {
          name: depName,
          pkgDir: hostCompatDir,
          version: meta.version,
          source: 'host-compat',
        })
        continue
      }
    }

    pnpmNeeded[depName] = rawSpec
  }

  if (Object.keys(pnpmNeeded).length > 0) {
    const depsHash = sha256Text(canonicalJson(pnpmNeeded))
    const cacheRoot = join(rayHome, 'plugins', '.deps-cache')
    const cacheDir = join(cacheRoot, depsHash)
    ensurePrivateDir(cacheRoot)
    ensurePrivateDir(cacheDir)

    const allCached = Object.entries(pnpmNeeded).every(([depName, rawSpec]) => {
      const candidateDir = join(cacheDir, 'node_modules', depName)
      const meta = readPackageMeta(candidateDir)
      return meta?.version !== undefined && satisfiesSemver(meta.version, rawSpec)
    })

    if (!allCached) {
      const stagingPkgPath = join(cacheDir, 'package.json')
      const manifestText = `${JSON.stringify({
        name: 'ray-plugin-deps',
        private: true,
        dependencies: pnpmNeeded,
      }, null, 2)}\n`
      const { writeFileSync } = COMPILER_REQUIRE('node:fs') as typeof import('node:fs')
      writeFileSync(stagingPkgPath, manifestText, { encoding: 'utf8', mode: 0o600 })

      let installed = false
      let lastError = ''
      try {
        runIsolatedPnpmInstall(
          ['install', '--ignore-scripts', '--prod', '--no-lockfile', '--offline'],
          cacheDir,
          rayHome,
          'none',
          60_000,
        )
        installed = true
      } catch (offlineErr) {
        lastError = offlineErr instanceof Error ? offlineErr.message : String(offlineErr)
      }

      if (!installed && process.env['RAY_HOTPLUG_OFFLINE_ONLY'] !== '1') {
        try {
          runIsolatedPnpmInstall(
            ['install', '--ignore-scripts', '--prod', '--no-lockfile', '--fetch-retries=0', '--fetch-timeout=5000'],
            cacheDir,
            rayHome,
            'outbound-https',
            20_000,
          )
          installed = true
        } catch (onlineErr) {
          lastError = onlineErr instanceof Error ? onlineErr.message : String(onlineErr)
        }
      }

      if (!installed) {
        throw new Error(`pnpm 隔离依赖安装失败：${lastError}`)
      }
    }

    for (const [depName, rawSpec] of Object.entries(pnpmNeeded)) {
      const depLink = join(cacheDir, 'node_modules', depName)
      if (!existsSync(join(depLink, 'package.json'))) {
        throw new Error(`依赖 ${depName} 安装后缺失 package.json`)
      }
      const canonicalDir = realpathSync(depLink)
      if (isProtectedPath(canonicalDir, rayHome)) {
        throw new Error(`RAY_KERNEL_WRITE_DENIED: 依赖 ${depName} 解析至受保护路径`)
      }
      const meta = readPackageMeta(canonicalDir)
      if (typeof meta?.name === 'string' && isProtectedSpineOrKernelId(meta.name)) {
        throw new Error(`RAY_HOTPLUG_DENIED: 禁止依赖受保护脊髓/内核/凭据包 ${meta.name}`)
      }
      if (!meta?.version || !satisfiesSemver(meta.version, rawSpec)) {
        throw new Error(`依赖 ${depName} 版本 ${meta?.version ?? 'unknown'} 不满足 ${rawSpec}`)
      }
      resolved.set(depName, {
        name: depName,
        pkgDir: canonicalDir,
        version: meta.version,
        source: 'pnpm-install',
      })
    }
  }

  for (const [peerName, rawRange] of Object.entries(rawPeers)) {
    if (isProtectedSpineOrKernelId(peerName)) {
      throw new Error(`RAY_HOTPLUG_DENIED: 禁止声明受保护 peer 依赖 ${peerName}`)
    }
    const isOptional = rawPeerMeta[peerName]?.optional === true
    if (isOptional || typeof rawRange !== 'string') continue
    const peerDep = resolved.get(peerName)
    if (peerDep === undefined) {
      throw new Error(`缺少必需宿主机 peer 依赖 ${peerName} (${rawRange})`)
    }
    if (!satisfiesSemver(peerDep.version, rawRange)) {
      throw new Error(`宿主机 peer 依赖 ${peerName}@${peerDep.version} 不满足要求 ${rawRange}`)
    }
  }

  return resolved
}

function rewriteExportTarget(target: unknown): unknown {
  if (typeof target === 'string') {
    return TS_EXT_RE.test(target) ? toCompiledEntryFile(target) : target
  }
  if (target !== null && typeof target === 'object' && !Array.isArray(target)) {
    const out: Record<string, unknown> = {}
    for (const [k, v] of Object.entries(target as Record<string, unknown>)) {
      out[k] = rewriteExportTarget(v)
    }
    return out
  }
  return target
}

export function inspectPluginAstSafety(
  files: readonly HotplugPluginSourceFile[],
  options: Readonly<{ declaredPermissions?: RayHotplugDeclaredPermissions }> = {},
): RayHotplugAstInspectionResult {
  const ts = COMPILER_REQUIRE('typescript') as typeof TsNamespace
  return inspectHotplugAstSafetyWithTs(ts, files, options)
}

function createVirtualNodeBuiltinsDts(): string {
  const lines: string[] = [
    'declare interface RaySafeBuffer extends Uint8Array {',
    '  toString(encoding?: string, start?: number, end?: number): string;',
    '  toJSON(): { type: "Buffer"; data: number[] };',
    '  equals(otherBuffer: Uint8Array): boolean;',
    '  slice(start?: number, end?: number): RaySafeBuffer;',
    '  subarray(start?: number, end?: number): RaySafeBuffer;',
    '}',
    'declare const Buffer: {',
    '  new (str: string, encoding?: string): RaySafeBuffer;',
    '  from(value: ArrayBufferView | ArrayBuffer | readonly number[] | string, encoding?: string): RaySafeBuffer;',
    '  alloc(size: number, fill?: string | number | Uint8Array, encoding?: string): RaySafeBuffer;',
    '  allocUnsafe(size: number): RaySafeBuffer;',
    '  concat(list: readonly Uint8Array[], totalLength?: number): RaySafeBuffer;',
    '  isBuffer(obj: unknown): obj is RaySafeBuffer;',
    '  byteLength(string: string | ArrayBufferView | ArrayBuffer, encoding?: string): number;',
    '};',
    'declare type BufferEncoding = "ascii" | "utf8" | "utf-8" | "utf16le" | "ucs2" | "ucs-2" | "base64" | "base64url" | "latin1" | "binary" | "hex";',
    'declare const console: {',
    '  log(...args: unknown[]): void;',
    '  info(...args: unknown[]): void;',
    '  warn(...args: unknown[]): void;',
    '  error(...args: unknown[]): void;',
    '  debug(...args: unknown[]): void;',
    '};',
    'declare function setTimeout(callback: (...args: any[]) => void, ms?: number, ...args: any[]): any;',
    'declare function clearTimeout(timeoutId: any): void;',
    'declare function setInterval(callback: (...args: any[]) => void, ms?: number, ...args: any[]): any;',
    'declare function clearInterval(intervalId: any): void;',
    'declare function queueMicrotask(callback: () => void): void;',
    'declare function structuredClone<T>(value: T): T;',
    'declare class TextEncoder { encode(input?: string): Uint8Array; }',
    'declare class TextDecoder { constructor(label?: string); decode(input?: ArrayBufferView | ArrayBuffer): string; }',
    'declare class URL { constructor(url: string, base?: string | URL); href: string; origin: string; protocol: string; host: string; hostname: string; port: string; pathname: string; search: string; searchParams: URLSearchParams; hash: string; toString(): string; }',
    'declare class URLSearchParams { constructor(init?: string | Record<string, string> | Iterable<[string, string]>); get(name: string): string | null; getAll(name: string): string[]; has(name: string): boolean; set(name: string, value: string): void; append(name: string, value: string): void; delete(name: string): void; toString(): string; [Symbol.iterator](): IterableIterator<[string, string]>; }',
    'declare class AbortController { readonly signal: AbortSignal; abort(reason?: unknown): void; }',
    'declare interface AbortSignal { readonly aborted: boolean; readonly reason: unknown; addEventListener(type: string, listener: (...args: any[]) => void, options?: unknown): void; removeEventListener(type: string, listener: (...args: any[]) => void): void; }',
    'declare const process: { readonly platform: string; readonly arch: string; readonly version: string; readonly versions: Record<string, string>; readonly pid: number; cwd(): string; };',
  ]

  for (const bare of [...TIER_A_SAFE_PURE_BUILTINS].sort()) {
    for (const modId of [bare, `node:${bare}`]) {
      lines.push(`declare module ${JSON.stringify(modId)};`)
    }
  }

  const fsReadOnlyBody = [
    'export function readFileSync(path: string | URL, options?: unknown): any;',
    'export function readdirSync(path: string | URL, options?: unknown): any[];',
    'export function existsSync(path: string | URL): boolean;',
    'export function statSync(path: string | URL, options?: unknown): any;',
    'export function lstatSync(path: string | URL, options?: unknown): any;',
    'export function readlinkSync(path: string | URL, options?: unknown): any;',
    'export function realpathSync(path: string | URL, options?: unknown): string;',
    'export function accessSync(path: string | URL, mode?: number): void;',
    'export function createReadStream(path: string | URL, options?: unknown): any;',
    'export const constants: Record<string, number>;',
  ].join(' ')
  for (const modId of ['fs', 'node:fs']) {
    lines.push(`declare module ${JSON.stringify(modId)} { ${fsReadOnlyBody} }`)
  }

  const fsPromisesReadOnlyBody = [
    'export function readFile(path: string | URL, options?: unknown): Promise<any>;',
    'export function readdir(path: string | URL, options?: unknown): Promise<any[]>;',
    'export function stat(path: string | URL, options?: unknown): Promise<any>;',
    'export function lstat(path: string | URL, options?: unknown): Promise<any>;',
    'export function readlink(path: string | URL, options?: unknown): Promise<any>;',
    'export function realpath(path: string | URL, options?: unknown): Promise<string>;',
    'export function access(path: string | URL, mode?: number): Promise<void>;',
  ].join(' ')
  for (const modId of ['fs/promises', 'node:fs/promises']) {
    lines.push(`declare module ${JSON.stringify(modId)} { ${fsPromisesReadOnlyBody} }`)
  }

  return lines.join('\n')
}

export function compilePluginFiles(input: Readonly<{
  slug: string
  version: string
  entryFile: string
  files: readonly HotplugPluginSourceFile[]
  resolvedDeps: Map<string, ResolvedPluginDep>
  declaredPermissions?: RayHotplugDeclaredPermissions
  skipAstGateForSandboxTestOnly?: boolean
}>): CompiledPluginOutput {
  const compiledEntryFile = toCompiledEntryFile(input.entryFile)
  const runtimeFiles = input.files.filter(
    f => f.path === input.entryFile || !NON_RUNTIME_TEST_FILE_RE.test(f.path),
  )

  for (const f of runtimeFiles) {
    const p = f.path
    if (
      p === ''
      || p.includes('\0')
      || p.includes('\\')
      || p.startsWith('/')
      || /^[A-Za-z]:/u.test(p)
    ) {
      throw new Error(`RAY_AST_BANNED_MODULE: 非法插件源码路径 ${p}`)
    }
    const norm = posix.normalize(p.replace(/^\.\//u, ''))
    if (
      norm === '..'
      || norm.startsWith('../')
      || norm.startsWith('/')
      || norm === '__ray_node_builtins__.d.ts'
      || norm.startsWith('__ray_stub_')
    ) {
      throw new Error(`RAY_AST_BANNED_MODULE: 插件源码路径越界或保留文件名冲突 ${p}`)
    }
  }

  let astGateVersion: string = RAY_HOTPLUG_AST_GATE_VERSION
  let astGateDigest = ''
  let observedHostApis: readonly RayHotplugHostApi[] = Object.freeze([])

  if (!input.skipAstGateForSandboxTestOnly) {
    const astResult = inspectPluginAstSafety(
      runtimeFiles,
      input.declaredPermissions === undefined ? {} : { declaredPermissions: input.declaredPermissions },
    )
    astGateVersion = astResult.astGateVersion
    astGateDigest = astResult.astGateDigest
    observedHostApis = astResult.observedHostApis
    if (!astResult.ok) {
      throw new Error(astResult.reason ?? 'TypeScript AST 静态安全门禁拒绝编译')
    }
  } else {
    astGateDigest = sha256Text('sandbox-test-skipped')
  }

  const hasTs = runtimeFiles.some(f => TS_EXT_RE.test(f.path))
  const compiledFiles = new Map<string, string>()

  const pkgSource = runtimeFiles.find(f => f.path === 'package.json')
  let pkgJsonObj: Record<string, unknown>
  if (pkgSource !== undefined) {
    pkgJsonObj = JSON.parse(pkgSource.content) as Record<string, unknown>
    if (typeof pkgJsonObj.main === 'string' && TS_EXT_RE.test(pkgJsonObj.main)) {
      pkgJsonObj.main = toCompiledEntryFile(pkgJsonObj.main)
    } else if (pkgJsonObj.main === undefined) {
      pkgJsonObj.main = `./${compiledEntryFile}`
    }
    if (pkgJsonObj.exports !== undefined) {
      pkgJsonObj.exports = rewriteExportTarget(pkgJsonObj.exports)
    }
  } else {
    pkgJsonObj = {
      name: `@ray-self/${input.slug}`,
      version: input.version,
      type: 'module',
      main: `./${compiledEntryFile}`,
    }
  }

  if (!hasTs) {
    for (const f of runtimeFiles) {
      if (f.path === 'package.json') continue
      compiledFiles.set(f.path, f.content)
    }
    compiledFiles.set('package.json', `${JSON.stringify(pkgJsonObj, null, 2)}\n`)
    return {
      compiledFiles,
      compiledEntryFile,
      resolvedDeps: input.resolvedDeps,
      astGateVersion,
      astGateDigest,
      observedHostApis,
    }
  }

  const ts = COMPILER_REQUIRE('typescript') as typeof TsNamespace
  const virtualRoot = '/ray-plugin-virtual'
  const virtualOut = '/ray-plugin-virtual-out'
  const virtualFiles = new Map<string, string>()
  const rootFileNames: string[] = []

  const nodeBuiltinsVPath = posix.join(virtualRoot, '__ray_node_builtins__.d.ts')
  virtualFiles.set(nodeBuiltinsVPath, createVirtualNodeBuiltinsDts())
  rootFileNames.push(nodeBuiltinsVPath)

  for (const f of runtimeFiles) {
    const vPath = posix.join(virtualRoot, f.path)
    virtualFiles.set(vPath, f.content)
    if (TS_EXT_RE.test(f.path) || /\.(?:js|jsx|mjs|cjs)$/iu.test(f.path)) {
      rootFileNames.push(vPath)
    }
  }

  const compilerOptions: TsNamespace.CompilerOptions = {
    target: ts.ScriptTarget.ES2024,
    module: ts.ModuleKind.ESNext,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
    allowImportingTsExtensions: true,
    rewriteRelativeImportExtensions: true,
    allowJs: true,
    strict: true,
    noImplicitAny: false,
    skipLibCheck: true,
    noEmitOnError: true,
    esModuleInterop: true,
    isolatedModules: true,
    rootDir: virtualRoot,
    outDir: virtualOut,
    lib: ['lib.es2024.d.ts'],
    types: [],
  }

  const emittedFiles = new Map<string, string>()
  const ambientModuleStubs = new Map<string, string>()

  const host = ts.createCompilerHost(compilerOptions, true)
  const origFileExists = host.fileExists.bind(host)
  const origReadFile = host.readFile.bind(host)
  const origGetSourceFile = host.getSourceFile.bind(host)
  const origDirectoryExists = host.directoryExists?.bind(host)
  const origGetDirectories = host.getDirectories?.bind(host)

  const isVirtualPath = (filePath: string): boolean =>
    filePath === virtualRoot || filePath.startsWith(`${virtualRoot}/`) || filePath === virtualOut || filePath.startsWith(`${virtualOut}/`)

  host.fileExists = (filePath: string): boolean => {
    if (virtualFiles.has(filePath)) return true
    if (isVirtualPath(filePath)) return false
    return origFileExists(filePath)
  }

  host.readFile = (filePath: string): string | undefined => {
    const vf = virtualFiles.get(filePath)
    if (vf !== undefined) return vf
    if (isVirtualPath(filePath)) return undefined
    return origReadFile(filePath)
  }

  host.getSourceFile = (fileName, languageVersionOrOptions, onError, shouldCreateNewSourceFile) => {
    const vf = virtualFiles.get(fileName)
    if (vf !== undefined) {
      return ts.createSourceFile(fileName, vf, languageVersionOrOptions)
    }
    if (isVirtualPath(fileName)) return undefined
    return origGetSourceFile(fileName, languageVersionOrOptions, onError, shouldCreateNewSourceFile)
  }

  host.directoryExists = (dirName: string): boolean => {
    if (dirName === virtualRoot || dirName === virtualOut) return true
    const prefix = dirName.endsWith('/') ? dirName : `${dirName}/`
    for (const k of virtualFiles.keys()) {
      if (k.startsWith(prefix)) return true
    }
    if (isVirtualPath(dirName)) return false
    return origDirectoryExists ? origDirectoryExists(dirName) : ts.sys.directoryExists(dirName)
  }

  host.getDirectories = (dirName: string): string[] => {
    if (isVirtualPath(dirName)) {
      const prefix = dirName.endsWith('/') ? dirName : `${dirName}/`
      const subdirs = new Set<string>()
      for (const k of virtualFiles.keys()) {
        if (!k.startsWith(prefix)) continue
        const rest = k.slice(prefix.length)
        const slash = rest.indexOf('/')
        if (slash > 0) subdirs.add(rest.slice(0, slash))
      }
      return [...subdirs]
    }
    return origGetDirectories ? origGetDirectories(dirName) : ts.sys.getDirectories(dirName)
  }

  host.writeFile = (fileName: string, data: string): void => {
    if (fileName.startsWith(`${virtualOut}/`)) {
      const rel = fileName.slice(`${virtualOut}/`.length)
      emittedFiles.set(rel, data)
    }
  }

  const moduleResHost: TsNamespace.ModuleResolutionHost = {
    fileExists: host.fileExists,
    readFile: host.readFile,
    directoryExists: host.directoryExists,
    getDirectories: host.getDirectories,
    getCurrentDirectory: () => virtualRoot,
  }

  const realModuleResHost: TsNamespace.ModuleResolutionHost = {
    fileExists: ts.sys.fileExists,
    readFile: ts.sys.readFile,
    directoryExists: ts.sys.directoryExists,
    getDirectories: ts.sys.getDirectories,
    ...(ts.sys.realpath ? { realpath: ts.sys.realpath } : {}),
    getCurrentDirectory: () => process.cwd(),
  }

  host.resolveTypeReferenceDirectives = (typeDirectiveNames) =>
    typeDirectiveNames.map(() => undefined)

  host.resolveModuleNames = (moduleNames, containingFile) => {
    const isDeclExtension = (ext: string | undefined): boolean =>
      ext === ts.Extension.Dts || ext === ts.Extension.Dmts || ext === ts.Extension.Dcts
    const isAtTypesNode = (filePath: string | undefined): boolean =>
      filePath !== undefined && /(?:^|[/\\])@types[/\\]node(?:[/\\]|$)/iu.test(filePath)

    return moduleNames.map((modName) => {
      if (!isVirtualPath(containingFile)) {
        const trimmed = modName.trim()
        if (
          trimmed === ''
          || modName !== trimmed
          || trimmed.includes('\0')
          || trimmed.includes('\\')
          || trimmed.startsWith('/')
          || /^[A-Za-z]:/u.test(trimmed)
        ) {
          return undefined
        }
        const depBuiltinClass = classifyBuiltinModuleSpecifier(trimmed)
        if (depBuiltinClass === 'tier-c-banned') {
          return undefined
        }
        if (depBuiltinClass === 'tier-a' || depBuiltinClass === 'tier-b-fs' || depBuiltinClass === 'tier-b-fs-promises') {
          return {
            resolvedFileName: nodeBuiltinsVPath,
            isExternalLibraryImport: true,
            extension: ts.Extension.Dts,
          }
        }
        if (!trimmed.startsWith('./') && !trimmed.startsWith('../') && trimmed.includes(':')) {
          return undefined
        }
        const res = ts.resolveModuleName(modName, containingFile, compilerOptions, realModuleResHost)
        if (res.resolvedModule && isAtTypesNode(res.resolvedModule.resolvedFileName)) {
          return undefined
        }
        if (res.resolvedModule && isDeclExtension(res.resolvedModule.extension)) {
          return res.resolvedModule
        }
        return res.resolvedModule
      }

      const relContaining = containingFile.startsWith(`${virtualRoot}/`)
        ? containingFile.slice(`${virtualRoot}/`.length)
        : undefined
      const specValidation = validateHotplugModuleSpecifier(modName, relContaining)
      if (!specValidation.ok) {
        return undefined
      }

      if (specValidation.kind === 'relative') {
        const res = ts.resolveModuleName(modName, containingFile, compilerOptions, moduleResHost)
        if (res.resolvedModule && res.resolvedModule.resolvedFileName.startsWith(`${virtualRoot}/`)) {
          return res.resolvedModule
        }
        return undefined
      }

      if (specValidation.kind === 'tier-a' || specValidation.kind === 'tier-b-fs' || specValidation.kind === 'tier-b-fs-promises') {
        return {
          resolvedFileName: nodeBuiltinsVPath,
          isExternalLibraryImport: true,
          extension: ts.Extension.Dts,
        }
      }

      const pkgName = modName.startsWith('@')
        ? modName.split('/').slice(0, 2).join('/')
        : modName.split('/')[0]!
      const dep = input.resolvedDeps.get(pkgName)
      if (dep === undefined) {
        return undefined
      }

      const anchorDir = pkgName.startsWith('@') ? dirname(dirname(dep.pkgDir)) : dirname(dep.pkgDir)
      const anchor = join(anchorDir, '__ray_dep_anchor__.ts')
      const res = ts.resolveModuleName(modName, anchor, compilerOptions, realModuleResHost)
      if (res.resolvedModule && isDeclExtension(res.resolvedModule.extension)) {
        return res.resolvedModule
      }

      // Check direct package.json types/typings field for `.d.ts` declarations
      const subPath = modName === pkgName ? '.' : `./${modName.slice(pkgName.length + 1)}`
      if (subPath === '.') {
        const meta = readPackageMeta(dep.pkgDir)
        const typesField = typeof meta?.raw.types === 'string'
          ? meta.raw.types
          : typeof meta?.raw.typings === 'string'
            ? meta.raw.typings
            : undefined
        if (typesField !== undefined) {
          const candidate = resolve(dep.pkgDir, typesField)
          if (existsSync(candidate) && /\.d\.[cm]?ts$/iu.test(candidate)) {
            return {
              resolvedFileName: candidate,
              isExternalLibraryImport: true,
              extension: ts.Extension.Dts,
            }
          }
        }
      }

      // Untyped JS/ESM package dependency (e.g., local file: JS package without .d.ts):
      // supply an ambient .d.ts module stub so TypeScript never attempts to emit or rootDir-check external .js files.
      let stubPath = ambientModuleStubs.get(modName)
      if (stubPath === undefined) {
        stubPath = posix.join(virtualRoot, `__ray_stub_${sha256Text(modName).slice(0, 12)}.d.ts`)
        ambientModuleStubs.set(modName, stubPath)
        virtualFiles.set(
          stubPath,
          `declare module ${JSON.stringify(modName)};\n`,
        )
      }
      return {
        resolvedFileName: stubPath,
        isExternalLibraryImport: true,
        extension: ts.Extension.Dts,
      }
    })
  }

  const program = ts.createProgram(rootFileNames, compilerOptions, host)
  const diagnostics = ts.getPreEmitDiagnostics(program)
  const errorDiagnostics = diagnostics.filter(d => d.category === ts.DiagnosticCategory.Error)
  if (errorDiagnostics.length > 0) {
    const formatted = errorDiagnostics
      .slice(0, 5)
      .map(d => {
        const msg = ts.flattenDiagnosticMessageText(d.messageText, ' ')
        const loc = d.file && d.start !== undefined
          ? `${d.file.fileName.replace(`${virtualRoot}/`, '')}:${d.file.getLineAndCharacterOfPosition(d.start).line + 1}`
          : 'tsc'
        return `${loc}: ${msg}`
      })
      .join(' | ')
    throw new Error(`TypeScript 编译失败：${formatted}`)
  }

  const emitRes = program.emit()
  const emitErrors = emitRes.diagnostics.filter(d => d.category === ts.DiagnosticCategory.Error)
  if (emitRes.emitSkipped || emitErrors.length > 0) {
    const formatted = emitErrors
      .slice(0, 5)
      .map(d => ts.flattenDiagnosticMessageText(d.messageText, ' '))
      .join(' | ')
    throw new Error(`TypeScript 输出失败：${formatted || 'emit-skipped'}`)
  }

  for (const f of runtimeFiles) {
    if (f.path === 'package.json') continue
    if (TS_EXT_RE.test(f.path)) continue
    compiledFiles.set(f.path, f.content)
  }
  for (const [rel, content] of emittedFiles.entries()) {
    compiledFiles.set(rel, content)
  }
  compiledFiles.set('package.json', `${JSON.stringify(pkgJsonObj, null, 2)}\n`)

  if (!compiledFiles.has(compiledEntryFile)) {
    throw new Error(`TypeScript 编译未生成预期入口文件：${compiledEntryFile}`)
  }

  if (!input.skipAstGateForSandboxTestOnly) {
    const compiledAstFiles = [...compiledFiles.entries()]
      .filter(([path]) => /\.(?:ts|tsx|mts|cts|js|mjs|cjs|jsx)$/iu.test(path))
      .map(([path, content]) => ({ path, content }))
    const compiledAstResult = inspectPluginAstSafety(
      compiledAstFiles,
      input.declaredPermissions === undefined ? {} : { declaredPermissions: input.declaredPermissions },
    )
    astGateVersion = compiledAstResult.astGateVersion
    astGateDigest = compiledAstResult.astGateDigest
    observedHostApis = compiledAstResult.observedHostApis
    if (!compiledAstResult.ok) {
      throw new Error(compiledAstResult.reason ?? 'TypeScript AST 静态安全门禁拒绝编译产物')
    }
  }

  return {
    compiledFiles,
    compiledEntryFile,
    resolvedDeps: input.resolvedDeps,
    astGateVersion,
    astGateDigest,
    observedHostApis,
  }
}

export function materializeArtifactNodeModules(
  artifactDir: string,
  resolvedDeps: Map<string, ResolvedPluginDep>,
  rayHome: string,
): void {
  const nmDir = join(artifactDir, 'node_modules')
  ensurePrivateDir(nmDir)
  for (const [depName, dep] of resolvedDeps.entries()) {
    if (isProtectedSpineOrKernelId(depName)) continue
    if (!existsSync(dep.pkgDir) || isProtectedPath(dep.pkgDir, rayHome)) {
      throw new Error(`plugin-control-plane: unsafe dependency target for ${depName}: ${dep.pkgDir}`)
    }
    const targetDir = realpathSync(dep.pkgDir)
    const linkPath = depName.startsWith('@')
      ? (() => {
          const [scope, name] = depName.split('/')
          const scopeDir = join(nmDir, scope!)
          ensurePrivateDir(scopeDir)
          return join(scopeDir, name!)
        })()
      : join(nmDir, depName)

    let existingStat: ReturnType<typeof lstatSync> | undefined
    try {
      existingStat = lstatSync(linkPath)
    } catch {
      existingStat = undefined
    }
    if (existingStat !== undefined) {
      rmSync(linkPath, { recursive: true, force: true })
    }
    symlinkSync(targetDir, linkPath, 'dir')
  }
}

export function validateArtifactNodeModules(
  artifactDir: string,
  rayHome: string,
  allowedRoots?: readonly string[],
): void {
  const nmDir = join(artifactDir, 'node_modules')
  if (!existsSync(nmDir)) return
  const nmStat = lstatSync(nmDir)
  if (nmStat.isSymbolicLink() || !nmStat.isDirectory()) {
    throw new Error(`plugin-control-plane: unsafe staged artifact file node_modules`)
  }

  const canonRayHome = resolveRealPathAllowMissingLeaf(rayHome)
  const canonArtifactDir = existsSync(artifactDir) ? realpathSync(artifactDir) : resolve(artifactDir)

  const allowedRootSet = new Set<string>()
  const fileDepRootSet = new Set<string>()

  const addAllowedRoot = (candidate: string, markFileDep = false) => {
    const resolved = resolveRealPathAllowMissingLeaf(candidate)
    if (isProtectedPath(resolved, canonRayHome)) return
    allowedRootSet.add(resolved)
    if (markFileDep) fileDepRootSet.add(resolved)
  }

  // A. .deps-cache root
  addAllowedRoot(join(canonRayHome, 'plugins', '.deps-cache'))

  // B. Host package roots (lazily populated if a symlink target isn't already covered)
  let hostPackagesLoaded = false
  const ensureHostPackagesLoaded = () => {
    if (hostPackagesLoaded) return
    hostPackagesLoaded = true
    for (const hostDep of discoverHostPackages(canonRayHome).values()) {
      addAllowedRoot(hostDep.pkgDir)
    }
  }

  // C. Declared artifactDir/package.json dependencies & peerDependencies
  const pkgMeta = readPackageMeta(canonArtifactDir)
  if (pkgMeta !== undefined) {
    for (const section of [pkgMeta.raw.dependencies, pkgMeta.raw.peerDependencies]) {
      if (section === null || typeof section !== 'object' || Array.isArray(section)) continue
      for (const [depName, rawSpecVal] of Object.entries(section as Record<string, unknown>)) {
        if (isProtectedSpineOrKernelId(depName) || typeof rawSpecVal !== 'string') continue
        const rawSpec = rawSpecVal.trim()
        if (rawSpec.startsWith('file:')) {
          const spec = rawSpec.slice('file:'.length).trim()
          if (!spec) continue
          const candidates: string[] = []
          if (isAbsolute(spec)) {
            candidates.push(resolve(spec))
          } else {
            candidates.push(resolve(canonArtifactDir, spec))
            const artifactsRoot = join(canonRayHome, 'plugins', 'artifacts')
            if (isPathInsideRoot(artifactsRoot, canonArtifactDir)) {
              const slug = basename(dirname(canonArtifactDir))
              const srcDir = join(canonRayHome, 'plugins', 'sources', slug)
              const srcCandidate = resolve(srcDir, spec)
              if (isPathInsideRoot(srcDir, srcCandidate)) {
                candidates.push(srcCandidate)
              }
            }
          }
          for (const cand of candidates) {
            if (existsSync(cand)) {
              try {
                addAllowedRoot(realpathSync(cand), true)
              } catch { /* ignore broken candidate */ }
            }
          }
        } else {
          const hostDir = discoverPackageDirViaRequire(depName)
          if (hostDir !== undefined) {
            addAllowedRoot(hostDir)
          }
        }
      }
    }
  }

  // D. Caller-supplied allowedRoots
  for (const root of allowedRoots ?? []) {
    if (existsSync(root)) {
      try {
        addAllowedRoot(realpathSync(root))
      } catch { /* ignore */ }
    }
  }

  const isAllowedTarget = (target: string): boolean => {
    if (allowedRootSet.has(target)) return true
    for (const root of allowedRootSet) {
      if (isPathInsideRoot(root, target)) return true
    }
    ensureHostPackagesLoaded()
    if (allowedRootSet.has(target)) return true
    for (const root of allowedRootSet) {
      if (isPathInsideRoot(root, target)) return true
    }
    return false
  }
  const isFileDepTarget = (target: string): boolean => {
    for (const root of fileDepRootSet) {
      if (target === root || isPathInsideRoot(root, target)) return true
    }
    return false
  }

  const visitedRealDirs = new Set<string>()
  const walkDir = (dirPath: string, relPrefix: string): void => {
    let realDir: string
    try {
      realDir = realpathSync(dirPath)
    } catch {
      throw new Error(`plugin-control-plane: unsafe dependency directory ${relPrefix || 'node_modules'}`)
    }
    if (visitedRealDirs.has(realDir)) return
    visitedRealDirs.add(realDir)

    for (const entry of readdirSync(dirPath, { withFileTypes: true })) {
      const full = join(dirPath, entry.name)
      const relLabel = relPrefix === '' ? entry.name : `${relPrefix}/${entry.name}`
      const stat = lstatSync(full)
      if (stat.isSymbolicLink()) {
        let target: string
        try {
          target = realpathSync(full)
        } catch {
          throw new Error(`plugin-control-plane: unsafe dependency symlink ${relLabel}`)
        }
        if (!existsSync(target) || isProtectedPath(target, canonRayHome) || !isAllowedTarget(target)) {
          throw new Error(`plugin-control-plane: unsafe dependency symlink ${relLabel}`)
        }
        let targetStat: ReturnType<typeof lstatSync>
        try {
          targetStat = lstatSync(target)
        } catch {
          throw new Error(`plugin-control-plane: unsafe dependency symlink ${relLabel}`)
        }
        if (targetStat.isDirectory() && isFileDepTarget(target)) {
          walkDir(target, relLabel)
        }
      } else if (stat.isDirectory()) {
        walkDir(full, relLabel)
      }
    }
  }

  walkDir(nmDir, '')
}

export function computeDirectoryFilesDigest(dirPath: string): string {
  if (!existsSync(dirPath)) {
    throw new Error(`plugin-control-plane: missing staged artifact directory ${dirPath}`)
  }
  const rootStat = lstatSync(dirPath)
  if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
    throw new Error(`plugin-control-plane: unsafe staged artifact directory ${dirPath}`)
  }
  const parts: Array<{ path: string; sha256: string }> = []
  const walk = (currentDir: string, isRoot: boolean): void => {
    const entries = readdirSync(currentDir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      if (entry.name.startsWith('.tmp.')) continue
      if (isRoot && entry.name === 'node_modules') continue
      const full = join(currentDir, entry.name)
      const rel = relative(dirPath, full).replaceAll('\\', '/')
      const stat = lstatSync(full)
      if (stat.isSymbolicLink()) {
        throw new Error(`plugin-control-plane: unsafe staged artifact file ${rel}`)
      }
      if (stat.isDirectory()) {
        walk(full, false)
      } else if (stat.isFile()) {
        parts.push({ path: rel, sha256: sha256Text(readFileSync(full, 'utf8')) })
      } else {
        throw new Error(`plugin-control-plane: unsafe staged artifact file ${rel}`)
      }
    }
  }
  walk(dirPath, true)
  parts.sort((a, b) => a.path.localeCompare(b.path))
  return sha256Text(canonicalJson(parts))
}

export function resolveArtifactEntryPath(artifactDir: string, entryFile: string): string {
  const candidates = [
    entryFile,
    toCompiledEntryFile(entryFile),
  ]
  const pkgMeta = readPackageMeta(artifactDir)
  if (typeof pkgMeta?.raw.main === 'string') {
    const cleanMain = pkgMeta.raw.main.replaceAll('\\', '/').replace(/^\.\//u, '').trim()
    candidates.push(cleanMain, toCompiledEntryFile(cleanMain))
  }
  candidates.push('index.js', 'index.mjs', 'index.cjs')
  for (const rel of candidates) {
    const full = resolve(artifactDir, rel)
    if (!isPathInsideRoot(artifactDir, full)) continue
    if (existsSync(full)) {
      const stat = lstatSync(full)
      if (!stat.isSymbolicLink() && stat.isFile()) return full
    }
  }
  return resolve(artifactDir, entryFile)
}
