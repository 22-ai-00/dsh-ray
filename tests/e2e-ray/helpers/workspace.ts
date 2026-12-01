import { createHash } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import { chmod, mkdir, mkdtemp, readFile, realpath, rm } from 'node:fs/promises'
import { tmpdir, userInfo } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

export const repoRoot = resolve(fileURLToPath(new URL('../../..', import.meta.url)))

export interface RayTempWorkspace {
  readonly root: string
  readonly rayHome: string
  readonly dshHome: string
  readonly workspace: string
  readonly stateDir: string
  readonly artifactsDir: string
  sqlitePath(name: string): string
  cleanup(): Promise<void>
}

export interface RayWorkspaceTracker {
  create(prefix?: string): Promise<RayTempWorkspace>
  cleanupAll(): Promise<void>
}

function isUnderTmp(candidate: string): boolean {
  return candidate === '/tmp' || candidate.startsWith('/tmp/')
}

function assertNotTmpOnData00Host(candidate: string, hasData00: boolean): void {
  if (hasData00 && isUnderTmp(candidate)) {
    throw new Error('resolveRayTmpBase: TMPDIR must not point to /tmp when /data00 exists')
  }
}

async function assertNearestAncestorNotTmp(target: string, hasData00: boolean): Promise<void> {
  if (!hasData00) return
  let current = target
  while (!existsSync(current)) {
    const parent = dirname(current)
    if (parent === current) return
    current = parent
  }
  const ancestorReal = await realpath(current)
  assertNotTmpOnData00Host(ancestorReal, hasData00)
}

function privateTmpSubdirName(): string {
  const tag = (typeof process.getuid === 'function' ? String(process.getuid()) : userInfo().username)
    .replaceAll(/[^a-zA-Z0-9._-]/g, '_')
  return `dsh-ray-e2e-${tag}`
}

async function ensurePrivateSubdirFallback(parentDir: string): Promise<string> {
  const fallback = join(parentDir, privateTmpSubdirName())
  await mkdir(fallback, { recursive: true, mode: 0o700 })
  const real = await realpath(fallback)
  await chmod(real, 0o700)
  return real
}

export async function resolveRayTmpBase(): Promise<string> {
  const hasData00 = existsSync('/data00')
  const configured = process.env['TMPDIR']
  if (configured !== undefined && configured.trim() !== '') {
    const resolved = resolve(configured.trim())
    assertNotTmpOnData00Host(resolved, hasData00)
    await assertNearestAncestorNotTmp(resolved, hasData00)
    await mkdir(resolved, { recursive: true, mode: 0o700 })
    const real = await realpath(resolved)
    assertNotTmpOnData00Host(real, hasData00)
    try {
      await chmod(real, 0o700)
      return real
    } catch (err) {
      if (!hasData00 && (err as NodeJS.ErrnoException)?.code === 'EPERM') {
        return ensurePrivateSubdirFallback(real)
      }
      throw err
    }
  }
  if (hasData00) {
    const userHomeOnData00 = join('/data00/home', userInfo().username)
    if (existsSync(userHomeOnData00)) {
      const fallback = join(userHomeOnData00, 't')
      await mkdir(fallback, { recursive: true, mode: 0o700 })
      const real = await realpath(fallback)
      await chmod(real, 0o700)
      return real
    }
    throw new Error('resolveRayTmpBase: TMPDIR is required when /data00 exists')
  }
  return ensurePrivateSubdirFallback(tmpdir())
}

export function createRayWorkspaceTracker(): RayWorkspaceTracker {
  const tracked = new Set<RayTempWorkspace>()

  return {
    async create(prefix = 'ray-e2e-'): Promise<RayTempWorkspace> {
      const base = await resolveRayTmpBase()
      const rawRoot = await mkdtemp(join(base, prefix))
      await chmod(rawRoot, 0o700)
      const root = await realpath(rawRoot)

      const ensurePrivateDir = async (dir: string): Promise<string> => {
        await mkdir(dir, { recursive: true, mode: 0o700 })
        await chmod(dir, 0o700)
        return realpath(dir)
      }

      const [rayHome, dshHome, workspace, stateDir, artifactsDir] = await Promise.all([
        ensurePrivateDir(join(root, 'ray-home')),
        ensurePrivateDir(join(root, 'dsh-home')),
        ensurePrivateDir(join(root, 'workspace')),
        ensurePrivateDir(join(root, 'state')),
        ensurePrivateDir(join(root, 'artifacts')),
      ])

      const handle: RayTempWorkspace = {
        root,
        rayHome,
        dshHome,
        workspace,
        stateDir,
        artifactsDir,
        sqlitePath(name: string): string {
          const filename = name.endsWith('.sqlite') ? name : `${name}.sqlite`
          return join(stateDir, filename)
        },
        async cleanup(): Promise<void> {
          tracked.delete(handle)
          await rm(root, { recursive: true, force: true })
        },
      }
      tracked.add(handle)
      return handle
    },

    async cleanupAll(): Promise<void> {
      const items = [...tracked]
      tracked.clear()
      const results = await Promise.allSettled(items.map(item => rm(item.root, { recursive: true, force: true })))
      const failures = results
        .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
        .map(result => result.reason)
      if (failures.length > 0) {
        throw new AggregateError(failures, 'createRayWorkspaceTracker: cleanupAll failed')
      }
    },
  }
}

export async function createIsolatedRayEnv(
  workspace: RayTempWorkspace,
  overrides: Readonly<Record<string, string | undefined>> = {},
): Promise<NodeJS.ProcessEnv> {
  const tmpBase = await resolveRayTmpBase()
  const env: NodeJS.ProcessEnv = {
    PATH: process.env['PATH'] ?? '/usr/local/bin:/usr/bin:/bin',
    HOME: workspace.root,
    TMPDIR: tmpBase,
    DSH_HOME: workspace.dshHome,
    RAY_HOME: workspace.rayHome,
  }
  for (const [key, value] of Object.entries(overrides)) {
    if (value === undefined) {
      delete env[key]
    } else {
      env[key] = value
    }
  }
  return env
}

export async function sha256File(filePath: string): Promise<string> {
  const buf = await readFile(filePath)
  return createHash('sha256').update(buf).digest('hex')
}

export function sha256FileSync(filePath: string): string {
  const buf = readFileSync(filePath)
  return createHash('sha256').update(buf).digest('hex')
}

function canonicalizeJsonValue(value: unknown, seen: Set<object>): string {
  if (value === null) return 'null'
  if (typeof value === 'boolean') return value ? 'true' : 'false'
  if (typeof value === 'string') return JSON.stringify(value)
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new TypeError(`sha256Json: non-finite number is not valid JSON (${String(value)})`)
    }
    return JSON.stringify(Object.is(value, -0) ? 0 : value)
  }
  if (typeof value === 'undefined' || typeof value === 'function' || typeof value === 'symbol' || typeof value === 'bigint') {
    throw new TypeError(`sha256Json: unsupported JSON value type (${typeof value})`)
  }
  if (typeof value !== 'object') {
    throw new TypeError(`sha256Json: unsupported value type (${typeof value})`)
  }
  if (seen.has(value)) {
    throw new TypeError('sha256Json: circular reference detected')
  }
  seen.add(value)
  try {
    if (Array.isArray(value)) {
      const items = Array.from(value as readonly unknown[], item =>
        item === undefined ? 'null' : canonicalizeJsonValue(item, seen),
      )
      return `[${items.join(',')}]`
    }
    const proto = Object.getPrototypeOf(value) as object | null
    if (proto !== Object.prototype && proto !== null) {
      throw new TypeError(`sha256Json: non-plain object is not supported (${proto.constructor?.name ?? 'unknown'})`)
    }
    const record = value as Record<string, unknown>
    const keys = Object.keys(record).sort()
    const entries: string[] = []
    for (const key of keys) {
      const propValue = record[key]
      if (propValue === undefined) continue
      entries.push(`${JSON.stringify(key)}:${canonicalizeJsonValue(propValue, seen)}`)
    }
    return `{${entries.join(',')}}`
  } finally {
    seen.delete(value)
  }
}

export function sha256Json(value: unknown): string {
  const canonical = canonicalizeJsonValue(value, new Set<object>())
  return createHash('sha256').update(canonical, 'utf8').digest('hex')
}
