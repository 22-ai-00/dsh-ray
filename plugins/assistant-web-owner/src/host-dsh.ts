import { execFile } from 'node:child_process'
import { constants, existsSync, lstatSync, realpathSync } from 'node:fs'
import { access, open, readFile, realpath } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { homedir, userInfo } from 'node:os'
import { basename, dirname, isAbsolute, join, normalize, relative, resolve, sep } from 'node:path'
import { promisify } from 'node:util'
import { isMap, isScalar, isSeq, type Node, type YAMLMap, type YAMLSeq } from 'yaml'

const execFileAsync = promisify(execFile)
const SEMVER_HOST_RE = /^(0|[1-9][0-9]{0,5})\.(0|[1-9][0-9]{0,5})\.(0|[1-9][0-9]{0,5})(?:-rc\.(0|[1-9][0-9]{0,5}))?$/u

/** Check whether a DSH host version satisfies `>=0.2.2-rc.5 <0.3.0` on the stable or `rc` channel. */
export function isSupportedHostVersion(version: string): boolean {
  const match = SEMVER_HOST_RE.exec(version)
  if (match === null) return false
  const major = Number(match[1])
  const minor = Number(match[2])
  const patch = Number(match[3])
  const rc = match[4] === undefined ? undefined : Number(match[4])
  if (major !== 0 || minor !== 2 || patch < 2) return false
  if (patch === 2) return rc === undefined || rc >= 5
  return true
}

export type Fail = (message: string) => never

export function globalDshDatabasePath(slug: string): string {
  return join(homedir(), '.dsh', `${slug}.sqlite`)
}

export function mergeConfigMaps(base: YAMLMap, overlay: YAMLMap, fail: Fail): YAMLMap {
  if (!isMap(base)) fail('config must be a mapping')
  const result = base.clone() as YAMLMap
  for (const pair of overlay.items) {
    if (!isScalar(pair.key) || typeof pair.key.value !== 'string') fail('config keys must be strings')
    const inherited = result.get(pair.key.value, true)
    const value = pair.value as Node | null
    result.set(pair.key.value, isMap(inherited) && isMap(value) ? mergeConfigMaps(inherited, value, fail) : value?.clone() ?? null)
  }
  return result
}

export function findExactRow(
  rows: YAMLSeq,
  slug: string,
  options: { required: boolean; allowDisabled?: boolean; label?: string },
  fail: Fail,
): YAMLMap | undefined {
  const id = `dsh-ray-${slug}`
  const name = `@dsh-ray/${slug}`
  const matches = rows.items.filter(item => isMap(item) && (item.get('id') === id || item.get('name') === name)) as YAMLMap[]
  if (matches.length > 1) fail(`duplicate or shadowed ${id}`)
  const found = matches[0]
  if (found === undefined) {
    if (options.required) fail(options.label ?? `install ${name} before setup`)
    return undefined
  }
  if (found.get('id') !== id || (found.has('name') && found.get('name') !== name)) fail(`invalid or disabled ${id}`)
  if (found.has('disabled') && found.get('disabled') !== false) {
    if (options.allowDisabled) return undefined
    fail(`invalid or disabled ${id}`)
  }
  return found
}

export function canonicalPath(value: string, label: string, fail: Fail, rejectLeafSymlink = false): string {
  let cursor = value
  const suffix: string[] = []
  for (;;) {
    let stat
    try {
      stat = lstatSync(cursor)
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') fail(`${label} has an inaccessible filesystem ancestor`)
      const parent = dirname(cursor)
      if (parent === cursor) fail(`${label} has no existing filesystem ancestor`)
      suffix.unshift(basename(cursor))
      cursor = parent
      continue
    }
    if (rejectLeafSymlink && suffix.length === 0 && stat.isSymbolicLink()) fail(`${label} must not be a symbolic link`)
    try {
      return resolve(realpathSync(cursor), ...suffix)
    } catch {
      fail(`${label} has an unresolved filesystem ancestor`)
    }
  }
}

function insideDirectory(parent: string, child: string): boolean {
  const rel = relative(parent, child)
  return rel !== '..' && !rel.startsWith(`..${sep}`) && !isAbsolute(rel)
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

export interface ResolvedRayHomeInfo {
  readonly rayHome: string | undefined
  readonly explicit: boolean
}

export function resolveConfiguredRayHomeWithSource(
  configRayHome: unknown,
  env: NodeJS.ProcessEnv = process.env,
): ResolvedRayHomeInfo {
  if (configRayHome !== undefined) {
    if (isExplicitlyDisabledRayHome(configRayHome)) return { rayHome: undefined, explicit: true }
    if (typeof configRayHome !== 'string') {
      throw new Error('rayHome must be an absolute path string or false')
    }
    const trimmed = configRayHome.trim()
    if (trimmed === '' || !isAbsolute(trimmed) || /[\p{Cc}*]/u.test(configRayHome)) {
      throw new Error(`rayHome must be an absolute path: ${configRayHome}`)
    }
    return { rayHome: canonicalAllowMissingLeaf(trimmed), explicit: true }
  }
  const envRay = env['RAY_HOME']
  if (typeof envRay === 'string' && envRay.trim() !== '') {
    if (isExplicitlyDisabledRayHome(envRay)) return { rayHome: undefined, explicit: true }
    const trimmed = envRay.trim()
    if (!isAbsolute(trimmed) || /[\p{Cc}*]/u.test(envRay)) {
      throw new Error(`RAY_HOME must be an absolute path: ${envRay}`)
    }
    return { rayHome: canonicalAllowMissingLeaf(trimmed), explicit: true }
  }
  return { rayHome: canonicalAllowMissingLeaf(defaultUserRayHome(env)), explicit: false }
}

export function resolveConfiguredRayHome(
  configRayHome: unknown,
  env: NodeJS.ProcessEnv = process.env,
): string | undefined {
  return resolveConfiguredRayHomeWithSource(configRayHome, env).rayHome
}

export function defaultRayPluginStatePath(rayHome: string, pluginSlug: string, ...segments: string[]): string {
  return join(rayHome, 'state', pluginSlug, ...segments)
}

export function selectDefaultPluginDbPath(
  dshHome: string,
  rayHomeInfo: ResolvedRayHomeInfo,
  raySubdir: string,
  rayFilename: string,
  legacySubdir: string,
  legacyFilename: string,
): string {
  const rayDb = rayHomeInfo.rayHome !== undefined ? defaultRayPluginStatePath(rayHomeInfo.rayHome, raySubdir, rayFilename) : undefined
  const legacyDb = join(dshHome, legacySubdir, legacyFilename)
  if (rayDb === undefined) return legacyDb
  if (rayHomeInfo.explicit) {
    if (existsSync(rayDb)) return rayDb
    if (existsSync(legacyDb)) return legacyDb
    return rayDb
  }
  if (existsSync(legacyDb)) return legacyDb
  if (existsSync(rayDb)) return rayDb
  return rayDb
}

function collectYamlRowMaps(rows: YAMLSeq): YAMLMap[] {
  const visited = new Set<unknown>()
  const collected: YAMLMap[] = []
  const visitSeq = (seq: YAMLSeq) => {
    if (visited.has(seq)) return
    visited.add(seq)
    for (const item of seq.items) visitNode(item)
  }
  const visitNode = (node: unknown) => {
    if (!isMap(node) || visited.has(node)) return
    visited.add(node)
    if (node.has('id') || node.has('name')) collected.push(node)
    for (const key of ['insert', 'update', 'entries', 'plugins'] as const) {
      const child = node.get(key, true)
      if (isSeq(child)) visitSeq(child)
      else if (isMap(child)) visitNode(child)
    }
    const cfg = node.get('config', true)
    if (isSeq(cfg)) visitSeq(cfg)
  }
  visitSeq(rows)
  return collected
}

export function resolveRayHomeFromYamlRowsWithSource(rowsList: readonly YAMLSeq[], env: NodeJS.ProcessEnv = process.env): ResolvedRayHomeInfo {
  for (const rows of rowsList) {
    for (const item of collectYamlRowMaps(rows)) {
      if (item.get('disabled') === true) continue
      const id = item.get('id')
      const name = item.get('name')
      const cfg = item.get('config', true)
      if (!isMap(cfg)) continue
      if (id === 'dsh-ray-assistant-policy' || name === '@dsh-ray/assistant-policy') {
        if (cfg.has('rayHome')) return resolveConfiguredRayHomeWithSource(cfg.get('rayHome'), env)
      }
      if (id === 'dsh-ray-personal-assistant' || name === '@dsh-ray/personal-assistant') {
        const policyCfg = cfg.get('assistantPolicy', true)
        if (isMap(policyCfg) && policyCfg.has('rayHome')) {
          return resolveConfiguredRayHomeWithSource(policyCfg.get('rayHome'), env)
        }
        if (cfg.has('rayHome')) {
          return resolveConfiguredRayHomeWithSource(cfg.get('rayHome'), env)
        }
      }
    }
  }
  return resolveConfiguredRayHomeWithSource(undefined, env)
}

export function resolveRayHomeFromYamlRows(rowsList: readonly YAMLSeq[], env: NodeJS.ProcessEnv = process.env): string | undefined {
  return resolveRayHomeFromYamlRowsWithSource(rowsList, env).rayHome
}

export function withinDshHome(resolvedPath: string, dshHome: string, label: string, fail: Fail): string {
  const canonical = canonicalPath(resolvedPath, label, fail, true)
  const homeRoot = canonicalPath(dshHome, 'DSH_HOME', fail)
  if (!insideDirectory(homeRoot, canonical)) fail(`${label} must be within DSH_HOME`)
  return canonical
}

export function withinDshOrRayHome(
  resolvedPath: string,
  dshHome: string,
  rayHome: string | undefined,
  label: string,
  fail: Fail,
): string {
  const canonical = canonicalPath(resolvedPath, label, fail, true)
  const homeRoot = canonicalPath(dshHome, 'DSH_HOME', fail)
  if (insideDirectory(homeRoot, canonical)) return canonical
  if (rayHome !== undefined && rayHome.trim() !== '') {
    let rayRoot: string
    try {
      rayRoot = canonicalAllowMissingLeaf(rayHome)
    } catch (error) {
      fail(error instanceof Error ? error.message : String(error))
    }
    if (insideDirectory(rayRoot, canonical)) return canonical
  }
  fail(`${label} must be within DSH_HOME or RAY_HOME`)
}

export function publishedDatabaseDefault(value: unknown, expected: string): boolean {
  return isScalar(value) && (value.tag === undefined || value.tag === 'tag:yaml.org,2002:str') && normalize(String(value.value)) === normalize(expected)
}

function pathExists(path: string, fail: Fail): boolean {
  try {
    lstatSync(path)
    return true
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false
    fail(`cannot inspect inherited database state at ${path}`)
  }
}

export function sqliteStateExists(databasePath: string, companion: boolean, fail: Fail): boolean {
  const databases = companion ? [databasePath, `${databasePath}.preparations`] : [databasePath]
  return databases.some(value => [value, `${value}-journal`, `${value}-wal`, `${value}-shm`].some(item => pathExists(item, fail)))
}

async function validateBoundHostExecutable(executable: string, dshHome: string, fail: Fail): Promise<string> {
  const canonicalHome = canonicalPath(dshHome, 'DSH_HOME', fail)
  let hostRoot = dirname(executable)
  for (;;) {
    try {
      const manifestPath = join(hostRoot, 'package.json')
      const manifest = JSON.parse(await readFile(manifestPath, 'utf8')) as {
        name?: string; version?: string; bin?: { dsh?: string }
      }
      if (manifest.name === '@deepseek-ai/dsh') {
        if (!isSupportedHostVersion(manifest.version ?? '') || typeof manifest.bin?.dsh !== 'string'
          || await realpath(join(hostRoot, manifest.bin.dsh)) !== executable
          || !insideDirectory(hostRoot, executable) || insideDirectory(canonicalHome, hostRoot)) {
          fail('selected dsh executable is not an approved Host')
        }
        const hostRequire = createRequire(manifestPath)
        const bootManifest = JSON.parse(await readFile(hostRequire.resolve('@deepseek-ai/dsh-app-boot/package.json'), 'utf8')) as {
          name?: string; version?: string
        }
        if (bootManifest.name !== '@deepseek-ai/dsh-app-boot' || !isSupportedHostVersion(bootManifest.version ?? '')) {
          fail('selected dsh boot does not match the Host')
        }
        return executable
      }
    } catch (error: unknown) {
      if (!(error instanceof Error) || !('code' in error) || error.code !== 'ENOENT') throw error
    }
    const parent = dirname(hostRoot)
    if (parent === hostRoot) break
    hostRoot = parent
  }
  fail('bound dsh executable is not owned by an approved Host')
}

/** Resolve the approved DSH executable bound under `$DSH_HOME/.dsh-ray-host.json`, failing closed on unsafe metadata. */
export async function resolveBoundHostExecutable(dshHome: string, fail: Fail): Promise<string | undefined> {
  const bindingPath = join(dshHome, '.dsh-ray-host.json')
  let handle
  try {
    handle = await open(bindingPath, constants.O_RDONLY | constants.O_NOFOLLOW)
  } catch (error: unknown) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return undefined
    fail('bound host file .dsh-ray-host.json is inaccessible or a symlink')
  }
  let raw: string
  try {
    const info = await handle.stat()
    if (!info.isFile() || info.nlink !== 1 || info.size < 1 || info.size > 16_384
      || (info.mode & 0o077) !== 0 || (process.getuid !== undefined && info.uid !== process.getuid())) {
      fail('bound host file .dsh-ray-host.json has unsafe permissions or type')
    }
    raw = await handle.readFile({ encoding: 'utf8' })
  } finally {
    await handle.close()
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    fail('bound host file .dsh-ray-host.json is invalid JSON')
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)
    || Object.keys(parsed).sort().join(',') !== 'cacheRoot,receiptDigest,schemaVersion,version') {
    fail('bound host file .dsh-ray-host.json has an unexpected schema')
  }
  const binding = parsed as { schemaVersion?: unknown; cacheRoot?: unknown; version?: unknown; receiptDigest?: unknown }
  if (binding.schemaVersion !== 1 || typeof binding.cacheRoot !== 'string' || !isAbsolute(binding.cacheRoot)
    || resolve(binding.cacheRoot) !== binding.cacheRoot || typeof binding.version !== 'string'
    || !isSupportedHostVersion(binding.version) || typeof binding.receiptDigest !== 'string'
    || !/^[a-f0-9]{64}$/u.test(binding.receiptDigest)) {
    fail('bound host file .dsh-ray-host.json names an unsupported or invalid Host')
  }
  const candidate = join(binding.cacheRoot, binding.version, 'node_modules', '.bin', 'dsh')
  try {
    await access(candidate)
  } catch (error: unknown) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return undefined
    throw error
  }
  return validateBoundHostExecutable(await realpath(candidate), dshHome, fail)
}

/** Run `dsh --profile <p> --dump-config` from PATH or fall back to verified `$DSH_HOME/.dsh-ray-host.json`. */
export async function dumpEffectiveProfile(dshHome: string, profile: string, fail: Fail, failureMessage: string): Promise<string> {
  const execOpts = {
    env: { ...process.env, DSH_HOME: dshHome },
    timeout: 30_000,
    maxBuffer: 8 * 1024 * 1024,
  }
  try {
    const result = await execFileAsync('dsh', ['--profile', profile, '--dump-config'], execOpts)
    return result.stdout
  } catch (error: unknown) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') {
      const executable = await resolveBoundHostExecutable(dshHome, fail)
      if (executable !== undefined) {
        try {
          const result = await execFileAsync(executable, ['--profile', profile, '--dump-config'], {
            ...execOpts,
            env: { ...process.env, DSH_HOME: dshHome, NODE_PATH: '', NODE_OPTIONS: '' },
          })
          return result.stdout
        } catch { fail(failureMessage) }
      }
    }
    fail(failureMessage)
  }
}
