import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { readdir, readFile } from 'node:fs/promises'
import { delimiter, isAbsolute, join, relative, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { parse as parseYaml, parseDocument, type Document } from 'yaml'
import { repoRoot, resolveRayTmpBase } from './workspace.ts'

export interface WorkspacePackageLocation {
  readonly kind: 'package' | 'plugin'
  readonly slug: string
  readonly dir: string
  readonly manifest: Record<string, unknown>
}

export interface WorkspacePackageManifest {
  readonly kind: 'package' | 'plugin'
  readonly slug: string
  readonly dir: string
  readonly name: string
  readonly version: string
  readonly publishConfig?: Readonly<{ access?: string }>
  readonly raw: Record<string, unknown>
}

export interface CordisPatchInfo {
  readonly slug: string
  readonly path: string
  readonly raw: string
  readonly parsed: unknown
  readonly document: Document
}

export interface CliBinResult {
  readonly exitCode: number | null
  readonly signal: NodeJS.Signals | null
  readonly stdout: string
  readonly stderr: string
  readonly timedOut: boolean
}

export interface RunCliBinOptions {
  readonly cwd?: string
  readonly env?: Readonly<Record<string, string | undefined>>
  readonly stdin?: string
  readonly timeoutMs?: number
}

function assertSafeSlug(slug: string): void {
  if (
    slug.trim() === '' ||
    slug.includes('..') ||
    slug.includes('/') ||
    slug.includes('\\') ||
    slug.includes('\0')
  ) {
    throw new Error(`Invalid workspace package slug: ${slug}`)
  }
}

function assertSafeSubpath(subpath: string): void {
  if (
    subpath.includes('..') ||
    subpath.includes('\\') ||
    subpath.startsWith('/') ||
    subpath.includes('\0')
  ) {
    throw new Error(`Invalid workspace package subpath: ${subpath}`)
  }
}

function assertWithinRoot(parentDir: string, targetPath: string, label: string): void {
  const rel = relative(parentDir, targetPath)
  if (rel.startsWith('..') || isAbsolute(rel)) {
    throw new Error(`${label} escapes base directory: ${targetPath}`)
  }
}

function extractExportTarget(entry: unknown): string | undefined {
  if (typeof entry === 'string') return entry
  if (entry === null || typeof entry !== 'object' || Array.isArray(entry)) return undefined
  const record = entry as Record<string, unknown>
  for (const key of ['import', 'node', 'default'] as const) {
    const candidate = extractExportTarget(record[key])
    if (candidate !== undefined) return candidate
  }
  return undefined
}

function resolveSourceFromBuiltTarget(pkgDir: string, builtTarget: string): string | undefined {
  const libMatch = /^\.\/lib\/(.+)\.(?:m?js)$/.exec(builtTarget)
  if (libMatch !== null) {
    const rel = libMatch[1]
    if (rel !== undefined) {
      for (const ext of ['.ts', '.tsx', '.mts'] as const) {
        const candidate = join(pkgDir, 'src', `${rel}${ext}`)
        if (existsSync(candidate)) return candidate
      }
    }
  }
  if (builtTarget.startsWith('./src/')) {
    const candidate = resolve(pkgDir, builtTarget)
    assertWithinRoot(pkgDir, candidate, 'package export')
    if (existsSync(candidate)) return candidate
  }
  return undefined
}

export async function readPackageManifest(pkgDir: string): Promise<Record<string, unknown>> {
  const raw = await readFile(join(pkgDir, 'package.json'), 'utf8')
  return JSON.parse(raw) as Record<string, unknown>
}

export async function resolveWorkspacePackageDir(slug: string): Promise<WorkspacePackageLocation> {
  assertSafeSlug(slug)
  for (const [kind, dirName] of [['plugin', 'plugins'], ['package', 'packages']] as const) {
    const dir = join(repoRoot, dirName, slug)
    const manifestPath = join(dir, 'package.json')
    if (existsSync(manifestPath)) {
      const manifest = await readPackageManifest(dir)
      return { kind, slug, dir, manifest }
    }
  }
  throw new Error(`Unknown workspace package: ${slug}`)
}

export async function readAllWorkspaceManifests(): Promise<readonly WorkspacePackageManifest[]> {
  const results: WorkspacePackageManifest[] = []
  for (const [kind, dirName] of [['package', 'packages'], ['plugin', 'plugins']] as const) {
    const baseDir = join(repoRoot, dirName)
    const entries = await readdir(baseDir, { withFileTypes: true })
    for (const entry of entries) {
      if (!entry.isDirectory()) continue
      const dir = join(baseDir, entry.name)
      const manifestPath = join(dir, 'package.json')
      if (!existsSync(manifestPath)) continue
      const raw = await readPackageManifest(dir)
      results.push({
        kind,
        slug: entry.name,
        dir,
        name: String(raw['name'] ?? ''),
        version: String(raw['version'] ?? ''),
        ...(typeof raw['publishConfig'] === 'object' && raw['publishConfig'] !== null
          ? { publishConfig: raw['publishConfig'] as { access?: string } }
          : {}),
        raw,
      })
    }
  }
  return results.sort((a, b) => a.name.localeCompare(b.name))
}

export async function loadWorkspacePackage<T = Record<string, unknown>>(
  slug: string,
  subpath?: string,
): Promise<T> {
  const { dir, manifest } = await resolveWorkspacePackageDir(slug)
  if (subpath !== undefined) {
    assertSafeSubpath(subpath)
  }
  const exportKey =
    subpath === undefined || subpath === '' || subpath === '.'
      ? '.'
      : subpath.startsWith('./')
        ? subpath
        : `./${subpath}`

  if (exportKey === './cordis.patch.yml' || exportKey === './package.json') {
    throw new Error(
      `Non-module export "${exportKey}" on "${slug}" cannot be imported; use readCordisPatch() or readPackageManifest()`,
    )
  }

  let resolvedPath: string | undefined
  const exportsField = manifest['exports']
  if (exportsField !== undefined) {
    if (typeof exportsField === 'string') {
      if (exportKey !== '.') {
        throw new Error(`Workspace subpath "${exportKey}" is not declared in ${slug}/package.json exports`)
      }
      resolvedPath = resolveSourceFromBuiltTarget(dir, exportsField)
    } else if (exportsField !== null && typeof exportsField === 'object' && !Array.isArray(exportsField)) {
      const exportsMap = exportsField as Record<string, unknown>
      if (!Object.hasOwn(exportsMap, exportKey)) {
        throw new Error(`Workspace subpath "${exportKey}" is not declared in ${slug}/package.json exports`)
      }
      const mappedTarget = extractExportTarget(exportsMap[exportKey])
      if (mappedTarget === undefined) {
        throw new Error(
          `Workspace subpath "${exportKey}" in ${slug}/package.json exports has no supported target`,
        )
      }
      resolvedPath = resolveSourceFromBuiltTarget(dir, mappedTarget)
    } else {
      throw new Error(`Workspace subpath "${exportKey}" is not declared in ${slug}/package.json exports`)
    }
  } else {
    const cleanSubpath = exportKey === '.' ? 'index' : exportKey.slice(2)
    const candidates = [
      join(dir, 'src', `${cleanSubpath}.ts`),
      join(dir, 'src', `${cleanSubpath}.tsx`),
      join(dir, 'src', `${cleanSubpath}.mts`),
      join(dir, 'src', cleanSubpath, 'index.ts'),
      join(dir, 'src', cleanSubpath, 'index.tsx'),
    ]
    resolvedPath = candidates.find(candidate => existsSync(candidate))
  }

  if (resolvedPath === undefined || !existsSync(resolvedPath)) {
    throw new Error(`Workspace export not found: ${slug}/${subpath ?? '.'}`)
  }
  assertWithinRoot(dir, resolvedPath, 'workspace module')

  return (await import(pathToFileURL(resolvedPath).href)) as T
}

export async function loadDshSystemPrompt<T = Record<string, unknown>>(): Promise<T> {
  const absPath = join(
    repoRoot,
    'plugins',
    'assistant-policy',
    'node_modules',
    '@deepseek-ai',
    'dsh-system-prompt',
    'lib',
    'index.js',
  )
  if (!existsSync(absPath)) {
    throw new Error(`Missing Host peer @deepseek-ai/dsh-system-prompt at ${absPath}`)
  }
  return (await import(pathToFileURL(absPath).href)) as T
}

export async function loadDshTools<T = Record<string, unknown>>(): Promise<T> {
  const absPath = join(
    repoRoot,
    'plugins',
    'assistant-delivery',
    'node_modules',
    '@deepseek-ai',
    'dsh-tools',
    'lib',
    'index.js',
  )
  if (!existsSync(absPath)) {
    throw new Error(`Missing Host peer @deepseek-ai/dsh-tools at ${absPath}`)
  }
  return (await import(pathToFileURL(absPath).href)) as T
}

export async function readCordisPatch(slug: string): Promise<CordisPatchInfo> {
  assertSafeSlug(slug)
  const patchPath = join(repoRoot, 'plugins', slug, 'cordis.patch.yml')
  if (!existsSync(patchPath)) {
    throw new Error(`Missing cordis.patch.yml for plugin: ${slug}`)
  }
  const raw = await readFile(patchPath, 'utf8')
  return {
    slug,
    path: patchPath,
    raw,
    parsed: parseYaml(raw),
    document: parseDocument(raw),
  }
}

function buildCanonicalAbsolutePathEnv(): string {
  const rawPath = process.env['PATH'] ?? ''
  const parts = rawPath
    .split(delimiter)
    .map(entry => entry.trim())
    .filter(entry => entry.length > 0 && isAbsolute(entry))
  return parts.length > 0 ? parts.join(delimiter) : '/usr/local/bin:/usr/bin:/bin'
}

export async function runCliBin(
  packageDir: string,
  binRelPath: string,
  args: readonly string[],
  envOverrides?: Readonly<Record<string, string | undefined>>,
  options?: Omit<RunCliBinOptions, 'env'>,
): Promise<CliBinResult> {
  const absPkgDir = isAbsolute(packageDir) ? resolve(packageDir) : resolve(repoRoot, packageDir)
  assertWithinRoot(repoRoot, absPkgDir, 'packageDir')

  const absBin = resolve(absPkgDir, binRelPath)
  assertWithinRoot(absPkgDir, absBin, 'binRelPath')
  if (!existsSync(absBin)) {
    throw new Error(`CLI binary not found: ${absBin}`)
  }

  const tmpBase = await resolveRayTmpBase()
  const childEnv: Record<string, string> = {
    PATH: buildCanonicalAbsolutePathEnv(),
    TMPDIR: tmpBase,
  }
  for (const key of ['LANG', 'LC_ALL', 'TZ', 'TERM'] as const) {
    const val = process.env[key]
    if (val !== undefined && val !== '') {
      childEnv[key] = val
    }
  }
  if (envOverrides !== undefined) {
    for (const [key, value] of Object.entries(envOverrides)) {
      if (value === undefined) {
        delete childEnv[key]
      } else {
        childEnv[key] = value
      }
    }
  }

  const timeoutMs = options?.timeoutMs ?? 12_000
  const cwd = options?.cwd ?? absPkgDir

  return await new Promise<CliBinResult>((resolveResult, rejectResult) => {
    const child = spawn(process.execPath, [absBin, ...args], {
      cwd,
      env: childEnv,
      shell: false,
      stdio: ['pipe', 'pipe', 'pipe'],
    })

    const stdoutChunks: Buffer[] = []
    const stderrChunks: Buffer[] = []
    let timedOut = false
    let settled = false
    let killTimer: NodeJS.Timeout | undefined

    const timer = setTimeout(() => {
      timedOut = true
      try {
        child.kill('SIGTERM')
      } catch {
        // ignore kill race
      }
      killTimer = setTimeout(() => {
        try {
          child.kill('SIGKILL')
        } catch {
          // ignore kill race
        }
      }, 1_000)
    }, timeoutMs)

    child.stdout.on('data', (chunk: Buffer) => {
      stdoutChunks.push(chunk)
    })
    child.stderr.on('data', (chunk: Buffer) => {
      stderrChunks.push(chunk)
    })
    child.on('error', err => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      if (killTimer !== undefined) clearTimeout(killTimer)
      rejectResult(err)
    })
    child.on('close', (exitCode, signal) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      if (killTimer !== undefined) clearTimeout(killTimer)
      resolveResult({
        exitCode,
        signal,
        stdout: Buffer.concat(stdoutChunks).toString('utf8'),
        stderr: Buffer.concat(stderrChunks).toString('utf8'),
        timedOut,
      })
    })

    if (options?.stdin !== undefined) {
      child.stdin.end(options.stdin, 'utf8')
    } else {
      child.stdin.end()
    }
  })
}

export async function runWorkspaceCliBin(
  slug: string,
  binName: string,
  args: readonly string[],
  options: RunCliBinOptions = {},
): Promise<CliBinResult> {
  const { dir, manifest } = await resolveWorkspacePackageDir(slug)
  const binField = manifest['bin']
  let binRelPath: string | undefined
  if (typeof binField === 'string') {
    binRelPath = binField
  } else if (binField !== null && typeof binField === 'object' && !Array.isArray(binField)) {
    const candidate = (binField as Record<string, unknown>)[binName]
    if (typeof candidate === 'string') {
      binRelPath = candidate
    }
  }
  if (binRelPath === undefined) {
    throw new Error(`CLI binary "${binName}" is not declared in ${slug}/package.json`)
  }
  const restOptions: Omit<RunCliBinOptions, 'env'> = {
    ...(options.cwd === undefined ? {} : { cwd: options.cwd }),
    ...(options.stdin === undefined ? {} : { stdin: options.stdin }),
    ...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
  }
  return runCliBin(dir, binRelPath, args, options.env, restOptions)
}
