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
import { randomUUID } from 'node:crypto'
import { dirname, join, relative, resolve } from 'node:path'
import { isPathInsideRoot, type RayPluginScopedState } from '@dsh-ray/assistant-growth-contract'

const MAX_PLUGIN_STATE_ENTRY_BYTES = 4 * 1024 * 1024
const MAX_PLUGIN_STATE_TOTAL_BYTES = 32 * 1024 * 1024
const STATE_KEY_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/u

function ensurePrivateDirNoSymlink(dirPath: string): void {
  if (existsSync(dirPath)) {
    const stat = lstatSync(dirPath)
    if (stat.isSymbolicLink() || !stat.isDirectory()) {
      throw new Error(`ray-plugin-state: unsafe directory: ${dirPath}`)
    }
    return
  }
  mkdirSync(dirPath, { recursive: true, mode: 0o700 })
  chmodSync(dirPath, 0o700)
}

function assertNoSymlinkInRelativeAncestors(rootDir: string, targetPath: string): void {
  const rel = relative(rootDir, targetPath).replaceAll('\\', '/')
  const parts = rel.split('/').filter(Boolean)
  let cursor = rootDir
  for (let i = 0; i < parts.length; i += 1) {
    cursor = join(cursor, parts[i]!)
    if (!existsSync(cursor)) break
    const st = lstatSync(cursor)
    if (st.isSymbolicLink()) {
      throw new Error(`ray-plugin-state: symlink forbidden at ${rel}`)
    }
    if (i < parts.length - 1 && !st.isDirectory()) {
      throw new Error(`ray-plugin-state: intermediate path is not a directory: ${rel}`)
    }
  }
}

function validateStateKey(rootDir: string, key: string): string {
  if (
    typeof key !== 'string'
    || key === ''
    || key.includes('\0')
    || key.includes('\r')
    || key.includes('\n')
    || key.includes('\\')
    || key.startsWith('/')
    || key.endsWith('/')
    || key.split('/').some(seg => seg === '' || seg === '.' || seg === '..')
    || !STATE_KEY_RE.test(key)
  ) {
    throw new Error(`ray-plugin-state: invalid state key: ${String(key)}`)
  }
  const target = resolve(rootDir, key)
  if (target === rootDir || !isPathInsideRoot(rootDir, target)) {
    throw new Error(`ray-plugin-state: key escapes plugin state root: ${key}`)
  }
  assertNoSymlinkInRelativeAncestors(rootDir, target)
  return target
}

function measureDirectoryBytes(rootDir: string, excludePath?: string): number {
  if (!existsSync(rootDir)) return 0
  let total = 0
  const walk = (dir: string): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.name.startsWith('.tmp.') || entry.isSymbolicLink()) continue
      const full = join(dir, entry.name)
      if (entry.isDirectory()) {
        walk(full)
      } else if (entry.isFile()) {
        if (excludePath !== undefined && full === excludePath) continue
        total += lstatSync(full).size
      }
    }
  }
  walk(rootDir)
  return total
}

export function createRayPluginScopedState(
  options: Readonly<{
    slug: string
    rootDir: string
    maxEntryBytes?: number
    maxTotalBytes?: number
  }>,
): RayPluginScopedState {
  const maxEntryBytes = options.maxEntryBytes ?? MAX_PLUGIN_STATE_ENTRY_BYTES
  const maxTotalBytes = options.maxTotalBytes ?? MAX_PLUGIN_STATE_TOTAL_BYTES
  ensurePrivateDirNoSymlink(dirname(options.rootDir))
  ensurePrivateDirNoSymlink(options.rootDir)
  const canonRoot = realpathSync(options.rootDir)

  const stateApi: RayPluginScopedState = {
    slug: options.slug,

    getText(key: string): string | undefined {
      const target = validateStateKey(canonRoot, key)
      let st: ReturnType<typeof lstatSync>
      try {
        st = lstatSync(target)
      } catch (err) {
        if ((err as NodeJS.ErrnoException)?.code === 'ENOENT') return undefined
        throw err
      }
      if (st.isSymbolicLink() || !st.isFile()) {
        throw new Error(`ray-plugin-state: unsafe state file for key ${key}`)
      }
      const fd = openSync(target, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW)
      try {
        const fst = fstatSync(fd)
        if (!fst.isFile() || fst.size > maxEntryBytes) {
          throw new Error(`ray-plugin-state: invalid or oversized state file for key ${key}`)
        }
        return readFileSync(fd, 'utf8')
      } finally {
        closeSync(fd)
      }
    },

    setText(key: string, value: string): void {
      if (typeof value !== 'string') {
        throw new Error('ray-plugin-state: setText value must be a string')
      }
      const bytes = Buffer.byteLength(value, 'utf8')
      if (bytes > maxEntryBytes) {
        throw new Error(`ray-plugin-state: entry for key "${key}" exceeds ${maxEntryBytes} byte limit`)
      }
      const target = validateStateKey(canonRoot, key)
      const currentTotal = measureDirectoryBytes(canonRoot, target)
      if (currentTotal + bytes > maxTotalBytes) {
        throw new Error(`ray-plugin-state: total plugin state quota (${maxTotalBytes} bytes) exceeded`)
      }
      const parentDir = dirname(target)
      const relParent = relative(canonRoot, parentDir).replaceAll('\\', '/')
      if (relParent !== '') {
        let cur = canonRoot
        for (const seg of relParent.split('/')) {
          cur = join(cur, seg)
          ensurePrivateDirNoSymlink(cur)
        }
      }
      if (existsSync(target)) {
        const st = lstatSync(target)
        if (st.isSymbolicLink() || !st.isFile()) {
          throw new Error(`ray-plugin-state: cannot overwrite unsafe target for key ${key}`)
        }
      }
      const tmpPath = join(parentDir, `.tmp.${process.pid}.${randomUUID()}`)
      const fd = openSync(
        tmpPath,
        fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_NOFOLLOW,
        0o600,
      )
      try {
        writeFileSync(fd, value, 'utf8')
      } finally {
        closeSync(fd)
      }
      chmodSync(tmpPath, 0o600)
      try {
        renameSync(tmpPath, target)
      } catch (err) {
        try { unlinkSync(tmpPath) } catch { /* ignore */ }
        throw err
      }
    },

    getJson<T = unknown>(key: string): T | undefined {
      const raw = stateApi.getText(key)
      if (raw === undefined) return undefined
      return JSON.parse(raw) as T
    },

    setJson(key: string, value: unknown): void {
      const serialized = JSON.stringify(value)
      if (typeof serialized !== 'string') {
        throw new Error(`ray-plugin-state: value for key "${key}" is not JSON-serializable`)
      }
      stateApi.setText(key, serialized)
    },

    delete(key: string): boolean {
      const target = validateStateKey(canonRoot, key)
      let st: ReturnType<typeof lstatSync>
      try {
        st = lstatSync(target)
      } catch (err) {
        if ((err as NodeJS.ErrnoException)?.code === 'ENOENT') return false
        throw err
      }
      if (st.isSymbolicLink() || !st.isFile()) {
        throw new Error(`ray-plugin-state: unsafe target for delete key ${key}`)
      }
      unlinkSync(target)
      return true
    },

    list(prefix?: string): readonly string[] {
      const out: string[] = []
      const walk = (dir: string): void => {
        for (const entry of readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
          if (entry.name.startsWith('.tmp.') || entry.isSymbolicLink()) continue
          const full = join(dir, entry.name)
          if (entry.isDirectory()) {
            walk(full)
          } else if (entry.isFile()) {
            const rel = relative(canonRoot, full).replaceAll('\\', '/')
            if (prefix === undefined || prefix === '' || rel.startsWith(prefix)) {
              out.push(rel)
            }
          }
        }
      }
      walk(canonRoot)
      return Object.freeze(out.sort((a, b) => a.localeCompare(b)))
    },
  }

  return Object.freeze(stateApi)
}
