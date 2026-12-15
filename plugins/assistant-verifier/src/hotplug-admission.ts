import { createHash, createPrivateKey, createPublicKey, generateKeyPairSync, randomUUID, sign } from 'node:crypto'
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
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join, posix, relative, resolve } from 'node:path'
import type * as TsNamespace from 'typescript'
import {
  canonicalGrowthJson,
  collectHotplugArtifactDependencies,
  computeDeclaredPermissionsDigest,
  computeHotplugAcceptanceContractDigest,
  computeHotplugDependenciesDigest,
  computeHotplugDirectoryFilesDigest,
  hotplugAdmissionSigningPayload,
  inspectHotplugAstSafetyWithTs,
  isPathInsideRoot,
  isProtectedHotplugSpineOrKernelId,
  normalizeDeclaredPermissions,
  normalizeHotplugAcceptanceContract,
  PROTECTED_CANONICAL_HOST_ONLY_SERVICES,
  publicKeyFingerprintSha256,
  RAY_HOTPLUG_ADMISSION_RECEIPT_PROTOCOL,
  verifyHotplugAdmissionReceipt,
  type RayHotplugAcceptanceContract,
  type RayHotplugAdmissionReceipt,
  type RayHotplugAdmissionReceiptBody,
  type RayHotplugDeclaredPermissions,
  type RayHotplugPluginKind,
} from '@dsh-ray/assistant-growth-contract'
import type { resolveUnifiedDenyPaths, runIsolatedSubprocess } from '@dsh-ray/assistant-isolation'

interface IsolationSubprocessHelper {
  resolveUnifiedDenyPaths: typeof resolveUnifiedDenyPaths
  runIsolatedSubprocess: typeof runIsolatedSubprocess
}

async function loadOptionalIsolation(): Promise<IsolationSubprocessHelper> {
  const mod = await import('@dsh-ray/assistant-isolation')
  if (typeof mod.resolveUnifiedDenyPaths !== 'function' || typeof mod.runIsolatedSubprocess !== 'function') {
    throw new Error('assistant-verifier: @dsh-ray/assistant-isolation lacks required subprocess sandbox exports')
  }
  return {
    resolveUnifiedDenyPaths: mod.resolveUnifiedDenyPaths,
    runIsolatedSubprocess: mod.runIsolatedSubprocess,
  }
}

const VERIFIER_REQUIRE = createRequire(import.meta.url)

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

const PROTECTED_CANONICAL_IDS = [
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
]

export interface HotplugAdmissionAuthorityInfo {
  readonly authorityId: string
  readonly keyId: string
  readonly keyFingerprint: string
  readonly publicKey: string
}

export interface HotplugPluginCertificationInput {
  readonly slug: string
  readonly version: string
  readonly kind: RayHotplugPluginKind
  readonly entryFile: string
  readonly artifactDir: string
  readonly artifactDigest: string
  readonly sourceDigest: string
  readonly rayHome: string
  readonly declaredPermissions: RayHotplugDeclaredPermissions
  readonly acceptanceContract: RayHotplugAcceptanceContract
  readonly expectedDependenciesDigest?: string
  readonly stubServices?: Readonly<Record<string, Readonly<{ plain?: Readonly<Record<string, unknown>>; methods?: readonly string[] }>>>
  readonly now?: number
}

export type HotplugPluginCertificationResult =
  | { readonly ok: true; readonly receipt: RayHotplugAdmissionReceipt }
  | { readonly ok: false; readonly reason: string }

function ensurePrivateDir(dirPath: string): void {
  if (existsSync(dirPath)) {
    const stat = lstatSync(dirPath)
    if (stat.isSymbolicLink() || !stat.isDirectory()) {
      throw new Error(`assistant-verifier: unsafe directory for admission key: ${dirPath}`)
    }
    return
  }
  mkdirSync(dirPath, { recursive: true, mode: 0o700 })
  chmodSync(dirPath, 0o700)
}

function isProtectedPath(candidatePath: string, rayHome: string): boolean {
  let canonRayHome = resolve(rayHome)
  try { canonRayHome = realpathSync(canonRayHome) } catch { /* keep resolved */ }
  let canonCandidate = resolve(candidatePath)
  try { canonCandidate = realpathSync(canonCandidate) } catch { /* keep resolved */ }
  for (const sub of PROTECTED_RAY_HOME_SUBDIRS) {
    const root = join(canonRayHome, sub)
    if (canonCandidate === root || isPathInsideRoot(root, canonCandidate)) return true
  }
  const norm = canonCandidate.replaceAll('\\', '/')
  return /\/credentials(?:-keychain)?(?:\/|$)/iu.test(norm)
}

function collectRuntimeFilesInArtifactDir(artifactDir: string): Array<{ path: string; content: string }> {
  const files: Array<{ path: string; content: string }> = []
  const walk = (dir: string, isRoot: boolean): void => {
    const entries = readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      if (entry.name.startsWith('.tmp.')) continue
      if (isRoot && entry.name === 'node_modules') continue
      const full = join(dir, entry.name)
      const stat = lstatSync(full)
      if (stat.isSymbolicLink()) {
        throw new Error(`assistant-verifier: symlink forbidden in artifactDir: ${relative(artifactDir, full)}`)
      }
      if (stat.isDirectory()) {
        walk(full, false)
      } else if (stat.isFile()) {
        const rel = relative(artifactDir, full).replaceAll('\\', '/')
        if (/\.(?:ts|tsx|mts|cts|js|mjs|cjs|jsx)$/iu.test(rel)) {
          files.push({ path: rel, content: readFileSync(full, 'utf8') })
        }
      }
    }
  }
  walk(artifactDir, true)
  return files
}

function resolveArtifactEntryFileOnDisk(artifactDir: string, entryFile: string): string {
  const norm = entryFile.replaceAll('\\', '/').replace(/^\.\//u, '').trim()
  const candidates = [norm, 'index.js', 'index.mjs', 'index.cjs']
  for (const rel of candidates) {
    const full = resolve(artifactDir, rel)
    if (!isPathInsideRoot(artifactDir, full)) continue
    if (existsSync(full)) {
      const st = lstatSync(full)
      if (!st.isSymbolicLink() && st.isFile()) return full
    }
  }
  throw new Error(`assistant-verifier: missing regular entryFile ${entryFile} in ${artifactDir}`)
}

function validateNodeModulesSymlinksOnDisk(artifactDir: string, rayHome: string): readonly string[] {
  const nmDir = join(artifactDir, 'node_modules')
  if (!existsSync(nmDir)) return []
  const nmStat = lstatSync(nmDir)
  if (nmStat.isSymbolicLink() || !nmStat.isDirectory()) {
    throw new Error('assistant-verifier: unsafe artifact node_modules')
  }
  const resolvedTargets = new Set<string>()
  const inspectEntry = (entryPath: string, label: string): void => {
    const st = lstatSync(entryPath)
    if (st.isSymbolicLink()) {
      let target: string
      try {
        target = realpathSync(entryPath)
      } catch {
        throw new Error(`assistant-verifier: broken dependency symlink ${label}`)
      }
      if (!existsSync(target) || isProtectedPath(target, rayHome)) {
        throw new Error(`assistant-verifier: unsafe dependency symlink ${label}`)
      }
      resolvedTargets.add(target)
      return
    }
    if (st.isDirectory()) {
      for (const child of readdirSync(entryPath, { withFileTypes: true })) {
        inspectEntry(join(entryPath, child.name), `${label}/${child.name}`)
      }
    }
  }
  for (const entry of readdirSync(nmDir, { withFileTypes: true })) {
    if (entry.name.startsWith('.')) continue
    const full = join(nmDir, entry.name)
    if (entry.name.startsWith('@')) {
      const scopeStat = lstatSync(full)
      if (scopeStat.isSymbolicLink() || !scopeStat.isDirectory()) {
        throw new Error(`assistant-verifier: unsafe scope dir ${entry.name}`)
      }
      for (const child of readdirSync(full, { withFileTypes: true })) {
        if (child.name.startsWith('.')) continue
        inspectEntry(join(full, child.name), `${entry.name}/${child.name}`)
      }
    } else {
      inspectEntry(full, entry.name)
    }
  }
  return [...resolvedTargets]
}

function resolveTypeScriptModule(): typeof TsNamespace {
  try {
    return VERIFIER_REQUIRE('typescript') as typeof TsNamespace
  } catch {
    try {
      const pluginCpReq = createRequire(
        resolve(dirname(VERIFIER_REQUIRE.resolve('@dsh-ray/assistant-growth-contract/package.json')), '..', '..', 'plugins', 'plugin-control-plane', 'package.json'),
      )
      return pluginCpReq('typescript') as typeof TsNamespace
    } catch {
      throw new Error('assistant-verifier: typescript compiler unavailable for AST verification')
    }
  }
}

const VERIFIER_PROBE_SCRIPT = `
import { spawnSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { chmodSync, closeSync, constants as fsConst, existsSync, fstatSync, lstatSync, mkdirSync, openSync, readdirSync, readFileSync, realpathSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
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
  trialTag,
  declaredPermissions,
  stubServices,
  resolvePaths,
  protectedCanonicalIds,
  protectedHostServiceIds,
  trialCwd,
  markerNonce,
} = payload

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

const trialCtx = new Context()
trialCtx.baseUrl = pathToFileURL(artifactDir + '/').href
const registeredTools = []
const hostApis = new Set(Array.isArray(declaredPermissions?.hostApis) ? declaredPermissions.hostApis : [])
if (hostApis.has('tools')) {
  trialCtx.provide('tools', {
    register: (def) => {
      const toolName = typeof def?.name === 'string' ? def.name : 'unknown'
      registeredTools.push(toolName)
      return () => {
        const idx = registeredTools.indexOf(toolName)
        if (idx >= 0) registeredTools.splice(idx, 1)
      }
    },
  })
}

const ensurePathInRoot = (rootDir, target) => {
  const absRoot = resolve(rootDir)
  const absTarget = resolve(target)
  if (absTarget === absRoot) return true
  const rel = relative(absRoot, absTarget)
  return rel !== '' && rel !== '..' && !rel.startsWith('..' + sep) && !isAbsolute(rel)
}

const canonTrialCwd = realpathSync(trialCwd)
const resolveCwdInsideTrial = (rawCwd) => {
  const candidate = resolve(canonTrialCwd, typeof rawCwd === 'string' && rawCwd.trim() !== '' ? rawCwd : canonTrialCwd)
  let probe = candidate
  while (!existsSync(probe)) {
    const parent = dirname(probe)
    if (parent === probe) break
    probe = parent
  }
  const realProbe = realpathSync(probe)
  if (!ensurePathInRoot(canonTrialCwd, realProbe)) {
    throw new Error('Trial working directory escapes trialCwd')
  }
  if (!ensurePathInRoot(canonTrialCwd, candidate)) {
    throw new Error('Trial working directory escapes trialCwd')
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

if (hostApis.has('subprocess')) {
  trialCtx.provide('subprocess', {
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
        timeout: Math.min(Number(spec?.graceMs ?? 5000) || 5000, 5000),
        maxBuffer: 1024 * 1024,
        encoding: 'utf8',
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
}

if (hostApis.has('shell')) {
  trialCtx.provide('shell', {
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
        timeout: timeoutMs,
        maxBuffer: 1024 * 1024,
        encoding: 'utf8',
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
}

if (hostApis.has('rayPluginState')) {
  const MAX_ENTRY_BYTES = 4 * 1024 * 1024
  const MAX_TOTAL_BYTES = 32 * 1024 * 1024
  const stateRoot = join(canonTrialCwd, '__plugin_state')
  mkdirSync(stateRoot, { recursive: true, mode: 0o700 })
  chmodSync(stateRoot, 0o700)
  const canonStateRoot = realpathSync(stateRoot)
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
      throw new Error('Invalid plugin state key: ' + String(key))
    }
    const target = resolve(canonStateRoot, key)
    if (target === canonStateRoot || !ensurePathInRoot(canonStateRoot, target)) {
      throw new Error('Plugin state key escapes root')
    }
    const rel = relative(canonStateRoot, target).replaceAll('\\\\', '/')
    let cursor = canonStateRoot
    const parts = rel.split('/').filter(Boolean)
    for (let i = 0; i < parts.length; i += 1) {
      cursor = join(cursor, parts[i])
      if (!existsSync(cursor)) break
      const st = lstatSync(cursor)
      if (st.isSymbolicLink()) throw new Error('Symlink forbidden in plugin state')
      if (i < parts.length - 1 && !st.isDirectory()) throw new Error('Non-directory in plugin state path')
    }
    return target
  }
  const measureBytes = (excludePath) => {
    let total = 0
    const walk = (dir) => {
      for (const e of readdirSync(dir, { withFileTypes: true })) {
        if (e.name.startsWith('.tmp.') || e.isSymbolicLink()) continue
        const full = join(dir, e.name)
        if (e.isDirectory()) walk(full)
        else if (e.isFile() && full !== excludePath) total += lstatSync(full).size
      }
    }
    walk(canonStateRoot)
    return total
  }
  trialCtx.provide('rayPluginState', {
    slug,
    getText(key) {
      const p = validateKey(key)
      if (!existsSync(p)) return undefined
      const st = lstatSync(p)
      if (st.isSymbolicLink() || !st.isFile()) throw new Error('Unsafe state file')
      const fd = openSync(p, fsConst.O_RDONLY | fsConst.O_NOFOLLOW)
      try {
        const fst = fstatSync(fd)
        if (!fst.isFile() || fst.size > MAX_ENTRY_BYTES) throw new Error('Unsafe or oversized state file')
        return readFileSync(fd, 'utf8')
      } finally { closeSync(fd) }
    },
    setText(key, value) {
      if (typeof value !== 'string') throw new Error('setText value must be a string')
      const bytes = Buffer.byteLength(value, 'utf8')
      if (bytes > MAX_ENTRY_BYTES) throw new Error('Entry exceeds 4 MiB limit')
      const p = validateKey(key)
      if (measureBytes(p) + bytes > MAX_TOTAL_BYTES) throw new Error('Total plugin state quota exceeded')
      const parentDir = dirname(p)
      const relParent = relative(canonStateRoot, parentDir).replaceAll('\\\\', '/')
      if (relParent !== '') {
        let cur = canonStateRoot
        for (const seg of relParent.split('/')) {
          cur = join(cur, seg)
          if (existsSync(cur)) {
            const st = lstatSync(cur)
            if (st.isSymbolicLink() || !st.isDirectory()) throw new Error('Unsafe plugin state directory')
          } else {
            mkdirSync(cur, { recursive: true, mode: 0o700 })
            chmodSync(cur, 0o700)
          }
        }
      }
      if (existsSync(p)) {
        const st = lstatSync(p)
        if (st.isSymbolicLink() || !st.isFile()) throw new Error('Cannot overwrite unsafe state target')
      }
      const tmp = join(parentDir, '.tmp.' + process.pid + '.' + randomUUID())
      const fd = openSync(tmp, fsConst.O_WRONLY | fsConst.O_CREAT | fsConst.O_EXCL | fsConst.O_NOFOLLOW, 0o600)
      try { writeFileSync(fd, value, 'utf8') } finally { closeSync(fd) }
      chmodSync(tmp, 0o600)
      renameSync(tmp, p)
    },
    getJson(key) {
      const raw = this.getText(key)
      return raw === undefined ? undefined : JSON.parse(raw)
    },
    setJson(key, value) {
      const s = JSON.stringify(value)
      if (typeof s !== 'string') throw new Error('Value is not JSON-serializable')
      this.setText(key, s)
    },
    delete(key) {
      const p = validateKey(key)
      if (!existsSync(p)) return false
      if (lstatSync(p).isSymbolicLink()) throw new Error('Symlink state file')
      unlinkSync(p)
      return true
    },
    list(prefix = '') {
      const out = []
      const walk = (dir) => {
        for (const e of readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
          if (e.name.startsWith('.tmp.') || e.isSymbolicLink()) continue
          const full = join(dir, e.name)
          if (e.isDirectory()) walk(full)
          else if (e.isFile()) {
            const rel = relative(canonStateRoot, full).replaceAll('\\\\', '/')
            if (!prefix || rel.startsWith(prefix)) out.push(rel)
          }
        }
      }
      walk(canonStateRoot)
      return Object.freeze(out.sort((a, b) => a.localeCompare(b)))
    },
  })
}

for (const [svcName, svcInfo] of Object.entries(stubServices ?? {})) {
  if (isProtected(svcName) || svcName === 'tools' || svcName === 'subprocess' || svcName === 'shell' || svcName === 'rayPluginState') continue
  const stub = { ...(svcInfo?.plain ?? {}) }
  for (const methodName of svcInfo?.methods ?? []) {
    stub[methodName] = () => undefined
  }
  trialCtx.provide(svcName, stub)
}

for (const svcName of declaredPermissions?.requiredServices ?? []) {
  if (isProtected(svcName) || trialCtx.get(svcName, false) !== undefined) continue
  trialCtx.provide(svcName, {})
}

let trialFiber
try {
  const moduleUrl = pathToFileURL(compiledEntryPath).href + '?verify=' + encodeURIComponent(trialTag)
  const mod = await import(moduleUrl)
  const pluginExport = mod.default ?? mod
  const valid = typeof pluginExport === 'function'
    || (pluginExport !== null && typeof pluginExport === 'object' && typeof pluginExport.apply === 'function')
  if (!valid) {
    throw new Error('Entry ' + entryFile + ' does not export a valid Cordis plugin')
  }
  for (const candidate of [mod.name, pluginExport?.name]) {
    if (typeof candidate === 'string' && isProtected(candidate)) {
      throw new Error('RAY_HOTPLUG_DENIED: protected export name ' + candidate)
    }
  }
  for (const key of ['verifyTrial', 'verifyLive']) {
    if (typeof mod?.[key] === 'function' || typeof pluginExport?.[key] === 'function' || typeof pluginExport?.prototype?.[key] === 'function') {
      throw new Error('RAY_SELF_ATTESTATION_REJECTED: ' + key)
    }
  }
  trialFiber = trialCtx.plugin(pluginExport, pluginExport?.Config ? {} : undefined)
  if (trialFiber?.inertia !== undefined) await trialFiber.inertia
  await Promise.resolve(trialFiber).catch(() => undefined)
  if (trialFiber?.state === 3) {
    throw new Error('Plugin ' + slug + '@' + version + ' failed independent verifier trial')
  }
  const isolateSym = symbols?.isolate ?? Symbol.for('cordis.isolate')
  const rootSym = symbols?.root ?? Symbol.for('cordis.root')
  const store = (trialCtx[rootSym] ?? trialCtx)?.[isolateSym] ?? {}
  const observedServices = Object.keys(store)
    .filter(k => k !== 'tools' && k !== 'subprocess' && k !== 'shell' && k !== 'rayPluginState' && !Object.prototype.hasOwnProperty.call(stubServices ?? {}, k))
    .sort()
  const toolsSnapshot = [...registeredTools].sort()
  await trialFiber.dispose()
  await trialCtx.fiber.dispose()
  const trialFiberDisposed = trialFiber.state === 4
  if (!trialFiberDisposed) {
    throw new Error('Trial fiber failed to dispose cleanly')
  }
  writeStdout(JSON.stringify({
    ok: true,
    nonce: markerNonce,
    registeredTools: toolsSnapshot,
    observedServices,
    trialFiberDisposed,
  }) + '\\n')
} catch (err) {
  if (trialFiber !== undefined) {
    try { await trialFiber.dispose() } catch {}
  }
  try { await trialCtx.fiber.dispose() } catch {}
  writeStdout(JSON.stringify({
    ok: false,
    reason: err instanceof Error ? err.message : String(err),
  }) + '\\n')
  process.exit(1)
}
`

export class HotplugAdmissionVerifier {
  readonly authorityId = 'assistant-verifier-hotplug-admission-v1'
  readonly keyId: string
  readonly keyFingerprint: string
  readonly publicKeyPem: string
  readonly #privateKey: ReturnType<typeof createPrivateKey>
  readonly #now: () => number

  constructor(databasePath: string, options: Readonly<{ now?: () => number }> = {}) {
    this.#now = options.now ?? Date.now
    if (databasePath === ':memory:') {
      const pair = generateKeyPairSync('ed25519')
      this.#privateKey = pair.privateKey
      this.publicKeyPem = pair.publicKey.export({ type: 'spki', format: 'pem' }) as string
    } else {
      const keyDir = dirname(resolve(databasePath))
      const keyPath = join(keyDir, 'hotplug-admission.ed25519.key')
      ensurePrivateDir(keyDir)
      if (existsSync(keyPath)) {
        const st = lstatSync(keyPath)
        if (st.isSymbolicLink() || !st.isFile()) {
          throw new Error(`assistant-verifier: unsafe admission key path: ${keyPath}`)
        }
        if ((st.mode & 0o077) !== 0) {
          throw new Error(`assistant-verifier: hotplug admission key permissions are not private: ${keyPath}`)
        }
        const fd = openSync(keyPath, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW)
        try {
          const fst = fstatSync(fd)
          if (!fst.isFile() || (fst.mode & 0o077) !== 0) {
            throw new Error(`assistant-verifier: unsafe hotplug admission key descriptor: ${keyPath}`)
          }
          const pem = readFileSync(fd, 'utf8')
          this.#privateKey = createPrivateKey(pem)
        } finally {
          closeSync(fd)
        }
      } else {
        const pair = generateKeyPairSync('ed25519')
        const pem = pair.privateKey.export({ type: 'pkcs8', format: 'pem' }) as string
        const tmpPath = join(keyDir, `.tmp.${process.pid}.${randomUUID()}.key`)
        const fd = openSync(
          tmpPath,
          fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_NOFOLLOW,
          0o600,
        )
        try {
          writeFileSync(fd, pem, 'utf8')
        } finally {
          closeSync(fd)
        }
        chmodSync(tmpPath, 0o600)
        try {
          renameSync(tmpPath, keyPath)
        } catch (err) {
          try { unlinkSync(tmpPath) } catch { /* ignore */ }
          throw err
        }
        chmodSync(keyPath, 0o600)
        this.#privateKey = pair.privateKey
      }
      const pubKey = createPublicKey(this.#privateKey)
      this.publicKeyPem = pubKey.export({ type: 'spki', format: 'pem' }) as string
    }

    this.keyFingerprint = publicKeyFingerprintSha256(this.publicKeyPem)
    this.keyId = `hotplug-${this.keyFingerprint.slice(0, 16)}`
  }

  authorityInfo(): HotplugAdmissionAuthorityInfo {
    return Object.freeze({
      authorityId: this.authorityId,
      keyId: this.keyId,
      keyFingerprint: this.keyFingerprint,
      publicKey: this.publicKeyPem,
    })
  }

  async verifyAndCertify(input: HotplugPluginCertificationInput): Promise<HotplugPluginCertificationResult> {
    try {
      const slug = input.slug.trim()
      const version = input.version.trim()
      if (isProtectedHotplugSpineOrKernelId(slug)) {
        return { ok: false, reason: `RAY_HOTPLUG_DENIED: ${slug} is a protected spine/kernel plugin` }
      }
      const artifactDir = resolve(input.artifactDir)
      if (!existsSync(artifactDir)) {
        return { ok: false, reason: `assistant-verifier: missing artifactDir ${artifactDir}` }
      }
      const artStat = lstatSync(artifactDir)
      if (artStat.isSymbolicLink() || !artStat.isDirectory()) {
        return { ok: false, reason: `assistant-verifier: unsafe artifactDir ${artifactDir}` }
      }
      const realArtifactDir = realpathSync(artifactDir)
      if (isProtectedPath(realArtifactDir, input.rayHome)) {
        return { ok: false, reason: 'RAY_HOTPLUG_DENIED: artifactDir inside protected Ray Home subtree' }
      }

      const actualArtifactDigest = computeHotplugDirectoryFilesDigest(realArtifactDir)
      if (actualArtifactDigest !== input.artifactDigest) {
        return { ok: false, reason: `assistant-verifier: artifactDigest mismatch for ${slug}@${version}` }
      }

      const pkgPath = join(realArtifactDir, 'package.json')
      if (existsSync(pkgPath)) {
        const pkgStat = lstatSync(pkgPath)
        if (pkgStat.isSymbolicLink() || !pkgStat.isFile()) {
          return { ok: false, reason: 'assistant-verifier: unsafe package.json in artifactDir' }
        }
        const pkg = JSON.parse(readFileSync(pkgPath, 'utf8')) as { name?: unknown }
        if (typeof pkg.name === 'string' && isProtectedHotplugSpineOrKernelId(pkg.name)) {
          return { ok: false, reason: `RAY_HOTPLUG_DENIED: protected package name ${pkg.name}` }
        }
      }

      const compiledEntryPath = resolveArtifactEntryFileOnDisk(realArtifactDir, input.entryFile)
      const depTargets = validateNodeModulesSymlinksOnDisk(realArtifactDir, input.rayHome)
      const actualDeps = collectHotplugArtifactDependencies(realArtifactDir, input.rayHome)
      const dependenciesDigest = computeHotplugDependenciesDigest(actualDeps)
      if (input.expectedDependenciesDigest !== undefined && dependenciesDigest !== input.expectedDependenciesDigest) {
        return { ok: false, reason: `assistant-verifier: dependenciesDigest mismatch for ${slug}@${version}` }
      }

      const declaredPermissions = normalizeDeclaredPermissions(input.declaredPermissions)
      const permissionsDigest = computeDeclaredPermissionsDigest(declaredPermissions)

      const runtimeFiles = collectRuntimeFilesInArtifactDir(realArtifactDir)
      const ts = resolveTypeScriptModule()
      const ast = inspectHotplugAstSafetyWithTs(ts, runtimeFiles, { declaredPermissions })
      if (!ast.ok) {
        return { ok: false, reason: ast.reason ?? 'assistant-verifier: AST static gate failed' }
      }

      const contract = normalizeHotplugAcceptanceContract(input.acceptanceContract)
      if (contract.slug !== slug || contract.version !== version || contract.kind !== input.kind) {
        return { ok: false, reason: 'assistant-verifier: acceptanceContract identity mismatch' }
      }
      if (canonicalGrowthJson(contract.requiredServices) !== canonicalGrowthJson(declaredPermissions.requiredServices)) {
        return { ok: false, reason: 'assistant-verifier: acceptanceContract requiredServices mismatch' }
      }
      const contractDigest = computeHotplugAcceptanceContractDigest(contract)

      // Independent isolated Stage 1 lifecycle probe inside assistant-verifier
      const tmpBase = existsSync(input.rayHome) && !lstatSync(input.rayHome).isSymbolicLink()
        ? join(input.rayHome, 'tmp')
        : tmpdir()
      ensurePrivateDir(tmpBase)
      const trialRoot = join(tmpBase, `av-hotplug-${slug}-${randomUUID()}`)
      mkdirSync(trialRoot, { recursive: true, mode: 0o700 })
      chmodSync(trialRoot, 0o700)
      const realTrialRoot = realpathSync(trialRoot)
      const realTrialCwd = join(realTrialRoot, 'cwd')
      const runnerDir = join(realTrialRoot, 'runner')
      mkdirSync(realTrialCwd, { recursive: true, mode: 0o700 })
      mkdirSync(runnerDir, { recursive: true, mode: 0o700 })

      let probeTools: string[] = []
      let probeServices: string[] = []
      try {
        const runnerPath = join(runnerDir, '__ray_verifier_probe.mjs')
        writeFileSync(runnerPath, VERIFIER_PROBE_SCRIPT, { encoding: 'utf8', mode: 0o600 })
        chmodSync(runnerPath, 0o600)

        const ro = new Set<string>([realArtifactDir, runnerDir])
        const resolvePaths = new Set<string>()
        const execDir = dirname(process.execPath)
        try { ro.add(realpathSync(execDir)) } catch { ro.add(execDir) }
        if (posix.basename(execDir) === 'bin' && existsSync(dirname(execDir))) {
          ro.add(dirname(execDir))
        }
        try {
          const cordisPkg = realpathSync(VERIFIER_REQUIRE.resolve('@deepseek-ai/cordis/package.json'))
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
        } catch { /* fail closed in child if missing */ }
        for (const depTarget of depTargets) {
          ro.add(depTarget)
          resolvePaths.add(depTarget)
          const enclosing = dirname(depTarget)
          if (posix.basename(enclosing) === 'node_modules' || posix.basename(enclosing) === '.deps-cache') {
            ro.add(enclosing)
            resolvePaths.add(enclosing)
          }
        }

        const isolation = await loadOptionalIsolation()
        const { denyPaths: rawDenyPaths } = isolation.resolveUnifiedDenyPaths({
          rayHome: input.rayHome,
          writableRoots: [realTrialCwd],
        })
        const denyPaths = rawDenyPaths.filter(d =>
          !isPathInsideRoot(d, realArtifactDir)
          && !isPathInsideRoot(d, realTrialRoot)
          && d !== realArtifactDir
          && d !== realTrialRoot,
        )

        const markerNonce = randomUUID()
        const stdinPayload = JSON.stringify({
          compiledEntryPath,
          entryFile: input.entryFile,
          artifactDir: realArtifactDir,
          slug,
          version,
          trialTag: `av-${randomUUID()}`,
          declaredPermissions,
          stubServices: input.stubServices ?? {},
          resolvePaths: [...resolvePaths],
          protectedCanonicalIds: PROTECTED_CANONICAL_IDS,
          protectedHostServiceIds: [...PROTECTED_CANONICAL_HOST_ONLY_SERVICES],
          trialCwd: realTrialCwd,
          markerNonce,
        })

        const subRes = await isolation.runIsolatedSubprocess({
          command: process.execPath,
          args: [runnerPath],
          cwd: realTrialCwd,
          env: {},
          stdin: stdinPayload,
          network: 'none',
          readOnlyPaths: [...ro].sort((a, b) => a.length - b.length || a.localeCompare(b)),
          writablePaths: [realTrialCwd],
          denyPaths,
          requireDenyPaths: true,
          timeoutMs: 20_000,
        })

        const lastLine = subRes.stdout.trim().split('\n').filter(Boolean).pop()
        let parsed: {
          ok?: unknown
          nonce?: unknown
          reason?: unknown
          registeredTools?: unknown
          observedServices?: unknown
          trialFiberDisposed?: unknown
        } | undefined
        if (lastLine) {
          try { parsed = JSON.parse(lastLine) as typeof parsed } catch { parsed = undefined }
        }
        if (
          !subRes.sandboxed
          || subRes.status !== 'succeeded'
          || subRes.exitCode !== 0
          || parsed?.ok !== true
          || parsed?.nonce !== markerNonce
          || parsed?.trialFiberDisposed !== true
        ) {
          const reason = typeof parsed?.reason === 'string' && parsed.reason !== ''
            ? parsed.reason
            : (subRes.reason ?? `assistant-verifier isolated probe failed (exit=${String(subRes.exitCode)})`)
          return { ok: false, reason }
        }
        probeTools = Array.isArray(parsed.registeredTools)
          ? parsed.registeredTools.filter((t): t is string => typeof t === 'string').sort()
          : []
        probeServices = Array.isArray(parsed.observedServices)
          ? parsed.observedServices.filter((s): s is string => typeof s === 'string').sort()
          : []
      } finally {
        try { rmSync(realTrialRoot, { recursive: true, force: true }) } catch { /* ignore */ }
      }

      if (canonicalGrowthJson(probeTools) !== canonicalGrowthJson([...contract.registeredTools])) {
        return {
          ok: false,
          reason: `assistant-verifier: acceptanceContract registeredTools mismatch (expected [${contract.registeredTools.join(',')}], observed [${probeTools.join(',')}])`,
        }
      }

      const trialObservationDigest = createHash('sha256')
        .update(canonicalGrowthJson({
          slug,
          version,
          kind: input.kind,
          artifactDigest: actualArtifactDigest,
          dependenciesDigest,
          permissionsDigest,
          contractDigest,
          registeredTools: probeTools,
          observedServices: probeServices,
          trialFiberDisposed: true,
        }), 'utf8')
        .digest('hex')

      const body: RayHotplugAdmissionReceiptBody = {
        protocol: RAY_HOTPLUG_ADMISSION_RECEIPT_PROTOCOL,
        receiptId: `hotplug-rcpt-${randomUUID()}`,
        authorityId: this.authorityId,
        keyId: this.keyId,
        keyFingerprint: this.keyFingerprint,
        artifact: {
          slug,
          version,
          kind: input.kind,
          entryFile: input.entryFile,
          artifactDigest: actualArtifactDigest,
          sourceDigest: input.sourceDigest,
          astGateVersion: ast.astGateVersion,
          astGateDigest: ast.astGateDigest,
        },
        dependencies: {
          items: actualDeps,
          dependenciesDigest,
        },
        permissions: {
          declared: declaredPermissions,
          permissionsDigest,
        },
        acceptance: {
          contractDigest,
          verifierMode: 'assistant-verifier-ed25519',
          trialObservationDigest,
          status: 'passed',
        },
        issuedAt: input.now ?? this.#now(),
      }

      const payloadBytes = Buffer.from(hotplugAdmissionSigningPayload(body), 'utf8')
      const signature = sign(null, payloadBytes, this.#privateKey).toString('base64url')
      const receipt: RayHotplugAdmissionReceipt = { ...body, signature }
      const selfCheck = verifyHotplugAdmissionReceipt(receipt, this.publicKeyPem)
      if (!selfCheck.ok) {
        return { ok: false, reason: selfCheck.reason }
      }
      return { ok: true, receipt: selfCheck.receipt }
    } catch (error) {
      return {
        ok: false,
        reason: error instanceof Error ? error.message : String(error),
      }
    }
  }
}
