import { getRayProtectedPaths, probeLinuxBwrapUsernsSync } from '@dsh-ray/assistant-growth-contract'
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import {
  accessSync,
  chmodSync,
  closeSync,
  constants,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readlinkSync,
  realpathSync,
  rmdirSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { createRequire } from 'node:module'
import { homedir } from 'node:os'
import { dirname, isAbsolute, join, posix } from 'node:path'

const require = createRequire(import.meta.url)

function findEnclosingPackageRoots(): string[] {
  const roots = new Set<string>()
  try {
    const cordisPkgPath = realpathSync(require.resolve('@deepseek-ai/cordis/package.json'))
    const cordisDir = dirname(cordisPkgPath)
    roots.add(cordisDir)
    // Walk up to find pnpm virtual store or enclosing node_modules so Cordis transitive deps resolve.
    let cur = cordisDir
    for (let i = 0; i < 6; i += 1) {
      const parent = dirname(cur)
      if (parent === cur) break
      const base = posix.basename(parent)
      if (base === 'node_modules' || base === '.pnpm') {
        roots.add(parent)
        if (base === '.pnpm') break
      }
      cur = parent
    }
  } catch {
    // Cordis resolution failure will surface fail-closed inside child trial.
  }
  const realExecPath = (() => {
    try {
      return realpathSync(process.execPath)
    } catch {
      return process.execPath
    }
  })()
  const addExecRoots = (execPathCandidate: string): void => {
    const dir = dirname(execPathCandidate)
    roots.add(dir)
    try {
      roots.add(realpathSync(dir))
    } catch {
      // ignore non-resolvable parent
    }
    const parent = dirname(dir)
    if (posix.basename(dir) === 'bin' && existsSync(parent)) {
      roots.add(parent)
      try {
        roots.add(realpathSync(parent))
      } catch {
        // ignore non-resolvable parent
      }
    }
  }
  addExecRoots(process.execPath)
  addExecRoots(realExecPath)
  return [...roots].sort((a, b) => a.length - b.length || a.localeCompare(b))
}

function resolveAllowMissingLeaf(target: string, depth = 0): string {
  if (depth > 16) return target
  try {
    return realpathSync(target)
  } catch {
    try {
      const info = lstatSync(target)
      if (info.isSymbolicLink()) {
        const linkTarget = readlinkSync(target)
        const resolved = linkTarget.startsWith('/') ? linkTarget : posix.resolve(dirname(target), linkTarget)
        return resolveAllowMissingLeaf(resolved, depth + 1)
      }
    } catch {
      // fall through to ancestor resolution
    }
    let cur = target
    const tail: string[] = []
    while (cur !== '/' && cur !== '.' && !existsSync(cur)) {
      const parent = dirname(cur)
      if (parent === cur) break
      tail.unshift(posix.basename(cur))
      cur = parent
    }
    try {
      const base = realpathSync(cur)
      return tail.length > 0 ? join(base, ...tail) : base
    } catch {
      return target
    }
  }
}

function isWithinOrEqual(candidate: string, root: string): boolean {
  const rel = posix.relative(root, candidate)
  return rel === '' || (!rel.startsWith('..') && !posix.isAbsolute(rel))
}

function expandTrialDenyPaths(rayHome: string): string[] {
  const set = new Set<string>()
  const addWithSidecars = (p: string): void => {
    if (!p || !isAbsolute(p)) return
    set.add(p)
    if (/\.(?:sqlite|sqlite3|db)$/iu.test(p)) {
      set.add(`${p}-wal`)
      set.add(`${p}-shm`)
      set.add(`${p}-journal`)
    }
    const resolved = resolveAllowMissingLeaf(p)
    if (resolved && isAbsolute(resolved)) {
      set.add(resolved)
      if (/\.(?:sqlite|sqlite3|db)$/iu.test(resolved)) {
        set.add(`${resolved}-wal`)
        set.add(`${resolved}-shm`)
        set.add(`${resolved}-journal`)
      }
    }
  }
  for (const p of getRayProtectedPaths(rayHome)) {
    addWithSidecars(p)
  }
  const home = homedir()
  const dshHome = process.env['DSH_HOME'] && isAbsolute(process.env['DSH_HOME'])
    ? process.env['DSH_HOME']
    : join(home, '.dsh')
  for (const dshDir of new Set([dshHome, join(home, '.dsh')])) {
    for (const rel of [
      '.credentials.yaml',
      '.dsh-ray-host.json',
      'credentials-keychain',
      'credentials-keychain/ledger.sqlite',
      'rsi-authorities',
      'assistant-policy/policy.sqlite',
      'assistant-verifier/verification.sqlite',
      'personal-memory/memory.sqlite',
      'personal-wiki/state.sqlite',
    ]) {
      addWithSidecars(join(dshDir, rel))
    }
  }
  addWithSidecars(join(home, '.ssh'))
  addWithSidecars(join(home, '.aws'))
  addWithSidecars(join(home, '.codex', 'auth.json'))
  if (process.env['CODEX_HOME'] && isAbsolute(process.env['CODEX_HOME'])) {
    addWithSidecars(join(process.env['CODEX_HOME'], 'auth.json'))
  }
  addWithSidecars(join(home, '.config', 'systemd', 'user'))
  const uid = process.getuid?.()
  if (typeof uid === 'number' && Number.isSafeInteger(uid) && uid >= 0) {
    addWithSidecars(`/run/user/${uid}/bus`)
    addWithSidecars(`/run/user/${uid}/systemd`)
  }
  if (process.env['XDG_RUNTIME_DIR'] && isAbsolute(process.env['XDG_RUNTIME_DIR'])) {
    addWithSidecars(join(process.env['XDG_RUNTIME_DIR'], 'bus'))
    addWithSidecars(join(process.env['XDG_RUNTIME_DIR'], 'systemd'))
  }
  return [...set].sort((a, b) => a.length - b.length || a.localeCompare(b))
}

function buildMacosTrialProfile(input: {
  readonly trialDir: string
  readonly roRoots: readonly string[]
  readonly denyPaths: readonly string[]
}): string {
  const quote = (value: string): string => JSON.stringify(value)
  const ancestors = new Set<string>(['/private', '/private/var', '/var', '/tmp', '/private/tmp'])
  const addAncestors = (targetPath: string): void => {
    if (!targetPath.startsWith('/')) return
    let cur = posix.dirname(targetPath)
    for (;;) {
      ancestors.add(cur)
      if (cur === '/') break
      const next = posix.dirname(cur)
      if (next === cur) break
      cur = next
    }
  }
  const realExecPath = (() => {
    try {
      return realpathSync(process.execPath)
    } catch {
      return process.execPath
    }
  })()
  for (const p of [
    process.execPath,
    realExecPath,
    ...input.roRoots,
    input.trialDir,
    '/usr/lib',
    '/System/Library',
    '/private/var/db/dyld',
  ]) {
    addAncestors(p)
  }
  const metadataClauses = [...ancestors]
    .filter(p => p.startsWith('/'))
    .sort()
    .map(p => `(literal ${quote(p)})`)
    .join(' ')
  const roClauses = input.roRoots
    .map(p => `(subpath ${quote(p)}) (literal ${quote(p)})`)
    .join(' ')
  const denyClauses = input.denyPaths
    .map(p => `(subpath ${quote(p)}) (literal ${quote(p)})`)
    .join(' ')
  return [
    '(version 1)',
    '(deny default)',
    '(allow process-fork)',
    '(allow process-exec)',
    '(allow signal (target same-sandbox))',
    '(allow process-info* (target same-sandbox))',
    '(allow sysctl-read)',
    metadataClauses ? `(allow file-read-metadata ${metadataClauses})` : '',
    '(allow file-read-data (literal "/"))',
    '(allow file-read* (subpath "/usr") (subpath "/bin") (subpath "/sbin") (subpath "/System") (subpath "/Library") (subpath "/private/var/db") (literal "/dev/null") (literal "/dev/urandom") (literal "/dev/random"))',
    roClauses ? `(allow file-read* ${roClauses})` : '',
    `(allow file-read* file-write* (subpath ${quote(input.trialDir)}) (literal ${quote(input.trialDir)}))`,
    denyClauses ? `(deny file-read* file-write* ${denyClauses})` : '',
  ].filter(Boolean).join(' ')
}

const TRIAL_RUNNER_SCRIPT = `
import { createRequire } from 'node:module'
import { pathToFileURL } from 'node:url'

const chunks = []
for await (const chunk of process.stdin) chunks.push(chunk)
const payload = JSON.parse(Buffer.concat(chunks).toString('utf8'))
const { entryPath, slug, config, deniedCanonicalIdentifiers, markerNonce } = payload

const canonicalId = raw => String(raw ?? '').trim().toLowerCase().replaceAll(/[^a-z0-9]/g, '')
const deniedSet = new Set(deniedCanonicalIdentifiers ?? [])

const require = createRequire(import.meta.url)
let cordisMod
try {
  cordisMod = await import('@deepseek-ai/cordis')
} catch {
  const resolved = require.resolve('@deepseek-ai/cordis', { paths: payload.resolvePaths ?? [] })
  cordisMod = await import(pathToFileURL(resolved).href)
}
const { Context } = cordisMod
const trialCtx = new Context()
trialCtx.baseUrl = pathToFileURL(payload.trialDir + '/').href
trialCtx.provide('tools', { register: () => () => {} })

let fiber
try {
  const mod = await import(pathToFileURL(entryPath).href + '?teach=' + encodeURIComponent(markerNonce))
  const pluginExport = mod.default ?? mod
  const isPlugin = typeof pluginExport === 'function'
    || (pluginExport !== null && typeof pluginExport === 'object' && typeof pluginExport.apply === 'function')
  if (!isPlugin) {
    process.stdout.write(JSON.stringify({ ok: false, reason: 'taught plugin ' + slug + ' does not export a Cordis plugin' }) + '\\n')
    process.exit(2)
  }
  for (const candidateName of [mod.name, pluginExport?.name]) {
    if (typeof candidateName === 'string' && deniedSet.has(canonicalId(candidateName))) {
      process.stdout.write(JSON.stringify({ ok: false, reason: 'RAY_HOTPLUG_DENIED: plugin export name=' + candidateName + ' belongs to protected spine/kernel' }) + '\\n')
      process.exit(3)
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
    process.stdout.write(JSON.stringify({
      ok: false,
      reason: 'taught plugin ' + slug + ' rejected: candidate self-attestation ' + forbiddenVerify + ' is abolished; independent verification required',
    }) + '\\n')
    process.exit(5)
  }
  fiber = trialCtx.plugin(pluginExport, config ?? {})
  if (fiber?.inertia !== undefined) await fiber.inertia
  await Promise.resolve(fiber).catch(() => undefined)
  if (fiber?.state === 3) {
    process.stdout.write(JSON.stringify({ ok: false, reason: 'taught plugin ' + slug + ' failed startup in isolated Stage 1 trial' }) + '\\n')
    process.exit(4)
  }
  process.stdout.write(JSON.stringify({ ok: true, nonce: markerNonce }) + '\\n')
} catch (error) {
  process.stdout.write(JSON.stringify({ ok: false, reason: error instanceof Error ? error.message : String(error) }) + '\\n')
  process.exit(1)
} finally {
  try { await fiber?.dispose?.() } catch {}
  try { await trialCtx.fiber?.dispose?.() } catch {}
}
`

export async function runOsIsolatedTeachingPluginTrial(input: {
  readonly rayHome: string
  readonly trialDir: string
  readonly entryFile: string
  readonly slug: string
  readonly config?: Readonly<Record<string, unknown>>
  readonly deniedCanonicalIdentifiers: readonly string[]
  readonly timeoutMs?: number
}): Promise<{ ok: boolean; reason?: string }> {
  const realTrialDir = realpathSync(input.trialDir)
  chmodSync(realTrialDir, 0o700)
  const runnerPath = join(realTrialDir, '__ray_teach_trial.mjs')
  writeFileSync(runnerPath, TRIAL_RUNNER_SCRIPT, { encoding: 'utf8', mode: 0o600 })
  chmodSync(runnerPath, 0o600)

  const entryPath = join(realTrialDir, input.entryFile)
  const resolvePaths = findEnclosingPackageRoots()
  const markerNonce = randomUUID()
  const denyPaths = expandTrialDenyPaths(input.rayHome)
  const stdinPayload = JSON.stringify({
    entryPath,
    trialDir: realTrialDir,
    slug: input.slug,
    config: input.config ?? {},
    deniedCanonicalIdentifiers: input.deniedCanonicalIdentifiers,
    resolvePaths,
    markerNonce,
  })
  const timeoutMs = input.timeoutMs ?? 15_000

  let executable: string
  let args: string[]
  let maskRoot: string | undefined
  const createdPlaceholders: Array<{ path: string; kind: 'file' | 'dir' }> = []

  if (process.platform === 'linux') {
    const bwrap = '/usr/bin/bwrap'
    const usernsProbe = probeLinuxBwrapUsernsSync(bwrap)
    if (!usernsProbe.available) {
      return {
        ok: false,
        reason: `OS sandbox unavailable (${bwrap}: ${usernsProbe.reason ?? 'userns-failed'}); failing closed for taught plugin trial ${input.slug}. ${usernsProbe.remediation ?? ''}`.trim(),
      }
    }
    const maskBase = process.env['TMPDIR'] && isAbsolute(process.env['TMPDIR'])
      ? process.env['TMPDIR']
      : dirname(realTrialDir)
    maskRoot = mkdtempSync(join(maskBase, 'ray-teach-mask-'))
    chmodSync(maskRoot, 0o700)
    const maskDir = join(maskRoot, 'd')
    const maskFile = join(maskRoot, 'f')
    mkdirSync(maskDir, { mode: 0o555 })
    chmodSync(maskDir, 0o555)
    writeFileSync(maskFile, '', { encoding: 'utf8', mode: 0o000 })
    chmodSync(maskFile, 0o000)

    const baseRo = ['/usr', '/bin', '/lib', '/lib64'].filter(p => existsSync(p))
    const extraRo = resolvePaths.filter(p =>
      !baseRo.some(b => isWithinOrEqual(p, b))
      && !isWithinOrEqual(p, realTrialDir))
    args = [
      '--unshare-user',
      '--unshare-ipc',
      '--unshare-pid',
      '--unshare-net',
      '--unshare-uts',
      '--unshare-cgroup-try',
      '--die-with-parent',
      '--new-session',
      '--clearenv',
    ]
    for (const base of baseRo) args.push('--ro-bind', base, base)
    if (existsSync('/etc/ld.so.cache')) args.push('--ro-bind', '/etc/ld.so.cache', '/etc/ld.so.cache')
    args.push('--proc', '/proc', '--dev', '/dev', '--tmpfs', '/tmp')
    for (const ro of extraRo) args.push('--ro-bind', ro, ro)
    args.push('--dir', realTrialDir, '--bind', realTrialDir, realTrialDir)
    const maskedDirs: string[] = []
    for (const denied of denyPaths) {
      const realDenied = resolveAllowMissingLeaf(denied)
      if (maskedDirs.some(dir => isWithinOrEqual(denied, dir) || isWithinOrEqual(realDenied, dir))) continue
      let info: ReturnType<typeof lstatSync> | undefined
      try {
        info = lstatSync(denied)
      } catch {
        info = undefined
      }
      if (!info) {
        // If a missing deny target sits inside the writable realTrialDir, mask it with a placeholder;
        // missing targets outside writable roots are already unmounted/read-only under --ro-bind / /.
        if (realDenied !== realTrialDir && isWithinOrEqual(realDenied, realTrialDir)) {
          const parent = posix.dirname(realDenied)
          let parentIsDir = false
          try { parentIsDir = lstatSync(parent).isDirectory() } catch { parentIsDir = false }
          if (parentIsDir) {
            const isFileLeaf = /\.(?:sqlite|sqlite3|db)(?:-(?:wal|shm|journal))?$/iu.test(realDenied)
              || /\.[A-Za-z0-9]{1,8}$/u.test(posix.basename(realDenied))
            if (isFileLeaf) {
              try {
                const fd = openSync(realDenied, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o000)
                closeSync(fd)
                createdPlaceholders.push({ path: realDenied, kind: 'file' })
              } catch { /* ignore */ }
              args.push('--ro-bind', maskFile, realDenied)
            } else {
              try {
                mkdirSync(realDenied, { mode: 0o000 })
                createdPlaceholders.push({ path: realDenied, kind: 'dir' })
              } catch { /* ignore */ }
              args.push('--ro-bind', maskDir, realDenied)
              maskedDirs.push(realDenied)
            }
          }
        }
        continue
      }
      const targetPath = info.isSymbolicLink() ? realDenied : denied
      let targetInfo: ReturnType<typeof lstatSync> | undefined = info
      if (info.isSymbolicLink()) {
        try {
          targetInfo = lstatSync(targetPath)
        } catch {
          targetInfo = undefined
        }
      }
      if (!targetInfo || targetInfo.isSymbolicLink()) continue
      if (targetInfo.isDirectory()) {
        args.push('--ro-bind', maskDir, targetPath)
        maskedDirs.push(targetPath)
      } else {
        args.push('--ro-bind', maskFile, targetPath)
      }
    }
    args.push(
      '--chdir', realTrialDir,
      '--setenv', 'PATH', '/usr/local/bin:/usr/bin:/bin',
      '--setenv', 'LANG', 'C',
      '--setenv', 'LC_ALL', 'C',
      '--setenv', 'HOME', realTrialDir,
      '--setenv', 'TMPDIR', realTrialDir,
      '--',
      process.execPath,
      runnerPath,
    )
    executable = bwrap
  } else if (process.platform === 'darwin') {
    const sandboxExec = '/usr/bin/sandbox-exec'
    try {
      accessSync(sandboxExec, constants.X_OK)
    } catch {
      return { ok: false, reason: `OS sandbox unavailable (${sandboxExec}); failing closed for taught plugin trial ${input.slug}` }
    }
    const profile = buildMacosTrialProfile({
      trialDir: realTrialDir,
      roRoots: resolvePaths,
      denyPaths,
    })
    executable = sandboxExec
    args = ['-p', profile, process.execPath, runnerPath]
  } else {
    return {
      ok: false,
      reason: `OS sandbox runner unavailable for platform ${process.platform} in standalone verifyPluginStandalone; failing closed`,
    }
  }

  try {
    return await new Promise<{ ok: boolean; reason?: string }>(resolvePromise => {
      let stdout = ''
      let stderr = ''
      let settled = false
      const child = spawn(executable, args, {
        cwd: realTrialDir,
        env: { PATH: '/usr/local/bin:/usr/bin:/bin', HOME: realTrialDir, TMPDIR: realTrialDir, LANG: 'C', LC_ALL: 'C' },
        stdio: ['pipe', 'pipe', 'pipe'],
        windowsHide: true,
      })
      const finish = (result: { ok: boolean; reason?: string }): void => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        resolvePromise(result)
      }
      const timer = setTimeout(() => {
        try { child.kill('SIGKILL') } catch { /* ignore */ }
        finish({ ok: false, reason: `taught plugin ${input.slug} OS-isolated trial timed out after ${timeoutMs}ms` })
      }, timeoutMs)

      child.stdout?.on('data', chunk => { stdout += String(chunk) })
      child.stderr?.on('data', chunk => { stderr += String(chunk) })
      child.on('error', err => {
        finish({ ok: false, reason: `taught plugin ${input.slug} OS-isolated trial spawn error: ${err.message}` })
      })
      child.on('close', (code, signal) => {
        const lastLine = stdout.trim().split('\n').filter(Boolean).pop()
        if (lastLine) {
          try {
            const parsed = JSON.parse(lastLine) as { ok?: unknown; nonce?: unknown; reason?: unknown }
            if (code === 0 && parsed.ok === true && parsed.nonce === markerNonce) {
              finish({ ok: true })
              return
            }
            if (typeof parsed.reason === 'string' && parsed.reason.length > 0) {
              finish({ ok: false, reason: parsed.reason })
              return
            }
          } catch {
            // Fall through to fail closed.
          }
        }
        const exitDetail = [
          `exit=${code ?? 'null'}`,
          signal ? `signal=${signal}` : '',
        ].filter(Boolean).join(' ')
        finish({
          ok: false,
          reason: `taught plugin ${input.slug} failed OS-isolated trial (${exitDetail})${stderr ? `: ${stderr.trim()}` : ''}`,
        })
      })
      child.stdin?.on('error', () => {})
      child.stdin?.end(stdinPayload)
    })
  } finally {
    for (const placeholder of createdPlaceholders.reverse()) {
      try {
        if (placeholder.kind === 'file') unlinkSync(placeholder.path)
        else rmdirSync(placeholder.path)
      } catch { /* ignore */ }
    }
    if (maskRoot) {
      try { rmSync(maskRoot, { recursive: true, force: true }) } catch { /* ignore */ }
    }
  }
}
