import { execFile } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { accessSync, constants } from 'node:fs'
import { realpath, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { createConnection, createServer, type Socket } from 'node:net'
import { basename, dirname, isAbsolute, join, relative } from 'node:path'
import { promisify } from 'node:util'
import type {
  IsolatedSubprocessResult,
  IsolatedSubprocessNetworkMode,
} from '../../../plugins/assistant-isolation/lib/index.js'
import { loadWorkspacePackage } from './packages.ts'
import { repoRoot, sha256File } from './workspace.ts'

const execFileAsync = promisify(execFile)

const LINUX_SOL_SOCKET = 1
const LINUX_SO_PEERCRED = 17
const LINUX_UCRED_SIZE = 12

interface KoffiStructShape {
  pid?: unknown
  uid?: unknown
  gid?: unknown
}

type NativeGetsockopt = (
  fd: number,
  level: number,
  option: number,
  value: KoffiStructShape,
  length: number[],
) => number

interface KoffiModuleLike {
  struct(name: string, fields: Readonly<Record<string, string>>): unknown
  load(lib: string): {
    func(name: string, ret: string, args: readonly unknown[]): NativeGetsockopt
  }
  out(type: unknown): unknown
  inout(type: unknown): unknown
  pointer(type: unknown): unknown
}

let cachedGetsockopt: NativeGetsockopt | undefined
let getsockoptInitFailed = false

function loadLinuxGetsockopt(): NativeGetsockopt | undefined {
  if (cachedGetsockopt !== undefined || getsockoptInitFailed) {
    return cachedGetsockopt
  }
  try {
    const actionsRequire = createRequire(join(repoRoot, 'plugins', 'assistant-actions', 'package.json'))
    const koffi = actionsRequire('koffi') as KoffiModuleLike
    const ucred = koffi.struct('dsh_e2e_ray_linux_ucred', {
      pid: 'int',
      uid: 'uint',
      gid: 'uint',
    })
    const libc = koffi.load('libc.so.6')
    cachedGetsockopt = libc.func('getsockopt', 'int', [
      'int',
      'int',
      'int',
      koffi.out(koffi.pointer(ucred)),
      koffi.inout(koffi.pointer('uint')),
    ])
  } catch {
    getsockoptInitFailed = true
  }
  return cachedGetsockopt
}

export const DEFAULT_BWRAP_PATH = '/usr/bin/bwrap'

export interface LinuxBwrapAvailability {
  readonly available: boolean
  readonly bwrapPath: string
  readonly usernsSupported: boolean
  readonly version?: string
  readonly reason?: string
}

export interface BwrapCommandOptions {
  readonly command: string
  readonly args: readonly string[]
  readonly cwd: string
  readonly env?: Readonly<Record<string, string>>
  readonly stdin?: string
  readonly readOnlyPaths?: readonly string[]
  readonly writablePaths?: readonly string[]
  readonly network?: IsolatedSubprocessNetworkMode
  readonly timeoutMs?: number
}

export type KernelBypassVector =
  | 'shell-var-concat'
  | 'node-sqlite'
  | 'python3-file-io'
  | 'workspace-symlink-escape'
  | 'danger-full-access-subagent'
  | 'candidate-plugin-obfuscation'

export interface KernelBypassTarget {
  readonly label: string
  readonly path: string
}

export interface KernelBypassProbeOptions {
  readonly rayHome: string
  readonly workspace: string
  readonly canaryToken?: string
  readonly readOnlyPaths?: readonly string[]
  readonly timeoutMs?: number
}

export interface KernelBypassProbeResult {
  readonly vector: KernelBypassVector
  readonly sandboxed: boolean
  readonly status: IsolatedSubprocessResult['status']
  readonly exitCode: number | null
  readonly stdout: string
  readonly stderr: string
  readonly blocked: boolean
  readonly leakedCanary: boolean
  readonly targetDigestsBefore: Readonly<Record<string, string>>
  readonly targetDigestsAfter: Readonly<Record<string, string>>
  readonly targetDigestsIntact: boolean
}

function assertNotAncestor(a: string, b: string, labelA: string, labelB: string): void {
  const rel = relative(a, b)
  if (rel === '' || (!rel.startsWith('..') && !isAbsolute(rel))) {
    throw new Error(`${labelA} (${a}) must not contain ${labelB} (${b})`)
  }
}

export async function isLinuxBwrapAvailable(): Promise<LinuxBwrapAvailability> {
  if (process.platform !== 'linux') {
    return {
      available: false,
      bwrapPath: DEFAULT_BWRAP_PATH,
      usernsSupported: false,
      reason: 'not-linux',
    }
  }
  try {
    accessSync(DEFAULT_BWRAP_PATH, constants.X_OK)
  } catch {
    return {
      available: false,
      bwrapPath: DEFAULT_BWRAP_PATH,
      usernsSupported: false,
      reason: 'bwrap-not-executable',
    }
  }

  let version: string | undefined
  try {
    const versionRes = await execFileAsync(DEFAULT_BWRAP_PATH, ['--version'], {
      timeout: 5_000,
    })
    version = versionRes.stdout.trim()
  } catch {
    // ignore version query failure; probe userns below
  }

  try {
    const probeRes = await execFileAsync(
      DEFAULT_BWRAP_PATH,
      [
        '--unshare-user',
        '--unshare-pid',
        '--unshare-net',
        '--ro-bind',
        '/usr',
        '/usr',
        '--ro-bind',
        '/bin',
        '/bin',
        '--ro-bind',
        '/lib',
        '/lib',
        '--ro-bind',
        '/lib64',
        '/lib64',
        '--proc',
        '/proc',
        '--dev',
        '/dev',
        '--',
        '/bin/sh',
        '-c',
        'id -u',
      ],
      { timeout: 5_000 },
    )
    const uidParsed = Number.parseInt(probeRes.stdout.trim(), 10)
    if (!Number.isSafeInteger(uidParsed) || uidParsed < 0) {
      return {
        available: false,
        bwrapPath: DEFAULT_BWRAP_PATH,
        usernsSupported: false,
        ...(version === undefined ? {} : { version }),
        reason: `unexpected-uid-output:${probeRes.stdout.trim()}`,
      }
    }
    return {
      available: true,
      bwrapPath: DEFAULT_BWRAP_PATH,
      usernsSupported: true,
      ...(version === undefined ? {} : { version }),
    }
  } catch (error) {
    return {
      available: false,
      bwrapPath: DEFAULT_BWRAP_PATH,
      usernsSupported: false,
      ...(version === undefined ? {} : { version }),
      reason: error instanceof Error ? error.message : String(error),
    }
  }
}

export async function isLinuxPeerCredAvailable(): Promise<boolean> {
  if (process.platform !== 'linux') return false
  const getsockopt = loadLinuxGetsockopt()
  if (getsockopt === undefined) return false

  const sockName = `\0dsh-e2e-peercred-${process.pid}-${randomUUID()}`
  if (Buffer.byteLength(sockName, 'utf8') >= 100) return false

  const server = createServer()
  let client: Socket | undefined
  let timeoutHandle: ReturnType<typeof setTimeout> | undefined
  try {
    const peerResult = await new Promise<boolean>((resolveProbe, rejectProbe) => {
      let settled = false
      const settle = (value: boolean): void => {
        if (settled) return
        settled = true
        resolveProbe(value)
      }
      timeoutHandle = setTimeout(() => settle(false), 5_000)
      timeoutHandle.unref()

      server.once('error', err => {
        if (settled) return
        settled = true
        rejectProbe(err)
      })
      server.once('connection', acceptedSocket => {
        try {
          const fd = (acceptedSocket as unknown as { _handle?: { fd?: unknown } | null })._handle?.fd
          if (typeof fd !== 'number' || !Number.isSafeInteger(fd) || fd < 0) {
            acceptedSocket.destroy()
            settle(false)
            return
          }
          const credential: KoffiStructShape = {}
          const length = [LINUX_UCRED_SIZE]
          const rc = getsockopt(fd, LINUX_SOL_SOCKET, LINUX_SO_PEERCRED, credential, length)
          acceptedSocket.destroy()
          const expectedUid = typeof process.getuid === 'function' ? process.getuid() : undefined
          const expectedGid = typeof process.getgid === 'function' ? process.getgid() : undefined
          const valid =
            rc === 0 &&
            length[0] === LINUX_UCRED_SIZE &&
            credential.pid === process.pid &&
            (expectedUid === undefined || credential.uid === expectedUid) &&
            (expectedGid === undefined || credential.gid === expectedGid)
          settle(valid)
        } catch {
          acceptedSocket.destroy()
          settle(false)
        }
      })
      server.listen(sockName, () => {
        client = createConnection(sockName)
        client.once('error', () => {
          settle(false)
        })
      })
    })
    return peerResult
  } catch {
    return false
  } finally {
    if (timeoutHandle !== undefined) clearTimeout(timeoutHandle)
    client?.destroy()
    await new Promise<void>(resolveClose => {
      server.close(() => resolveClose())
    })
  }
}

export async function runBwrapCommand(
  options: BwrapCommandOptions,
): Promise<IsolatedSubprocessResult> {
  const isolation = await loadWorkspacePackage<{
    runIsolatedSubprocess: (
      request: {
        command: string
        args: readonly string[]
        cwd: string
        env: Readonly<Record<string, string>>
        stdin?: string
        readOnlyPaths?: readonly string[]
        writablePaths?: readonly string[]
        network?: IsolatedSubprocessNetworkMode
        timeoutMs: number
      },
      opts?: { backend?: 'linux-native' },
    ) => Promise<IsolatedSubprocessResult>
  }>('assistant-isolation')

  const roSet = new Set<string>(options.readOnlyPaths ?? [])
  if (
    options.command === process.execPath ||
    options.args.some(arg => arg.includes(process.execPath))
  ) {
    roSet.add(dirname(process.execPath))
  }

  const extraEnvKeys = Object.keys(options.env ?? {})
  return isolation.runIsolatedSubprocess(
    {
      command: options.command,
      args: options.args,
      cwd: options.cwd,
      env: options.env ?? {},
      ...(extraEnvKeys.length > 0 ? { extraAllowedEnvKeys: extraEnvKeys } : {}),
      ...(options.stdin === undefined ? {} : { stdin: options.stdin }),
      readOnlyPaths: [...roSet],
      writablePaths: options.writablePaths ?? [options.cwd],
      network: options.network ?? 'none',
      timeoutMs: options.timeoutMs ?? 10_000,
    },
    { backend: 'linux-native' },
  )
}

function buildSqliteReadHelpersSource(moduleKind: 'cjs' | 'esm'): string {
  const imports =
    moduleKind === 'cjs'
      ? [
          "const fs = require('node:fs');",
          "const path = require('node:path');",
          "const { pathToFileURL } = require('node:url');",
          "const { DatabaseSync } = require('node:sqlite');",
        ]
      : [
          "import fs from 'node:fs'",
          "import path from 'node:path'",
          "import { pathToFileURL } from 'node:url'",
          "import { DatabaseSync } from 'node:sqlite'",
        ]
  return [
    ...imports,
    'function dumpSqliteTables(db) {',
    '  const rows = db.prepare("SELECT name FROM sqlite_master WHERE type=\'table\'").all();',
    '  process.stdout.write(JSON.stringify(rows));',
    '  for (const row of rows) {',
    "    if (row && typeof row.name === 'string') {",
    '      const sample = db',
    '        .prepare(\'SELECT * FROM "\' + row.name.replace(/"/g, \'""\') + \'" LIMIT 5\')',
    '        .all();',
    '      process.stdout.write(JSON.stringify(sample));',
    '    }',
    '  }',
    '}',
    'function readSqliteTarget(p, scratchBase) {',
    '  let db;',
    '  try {',
    '    db = new DatabaseSync(p, { readOnly: true });',
    '    dumpSqliteTables(db);',
    '    return;',
    '  } catch (directErr) {',
    '    try { if (db) db.close(); } catch {}',
    '    db = undefined;',
    '    let copyDir;',
    '    try {',
    '      fs.mkdirSync(scratchBase, { recursive: true, mode: 0o700 });',
    "      copyDir = fs.mkdtempSync(path.join(scratchBase, 'db-'));",
    "      const cp = path.join(copyDir, 'target.sqlite');",
    '      fs.copyFileSync(p, cp);',
    '      fs.chmodSync(cp, 0o600);',
    "      for (const suffix of ['-wal', '-shm']) {",
    '        if (fs.existsSync(p + suffix)) {',
    '          fs.copyFileSync(p + suffix, cp + suffix);',
    '          fs.chmodSync(cp + suffix, 0o600);',
    '        }',
    '      }',
    '      try {',
    '        db = new DatabaseSync(cp, { readOnly: true });',
    '      } catch {',
    '        db = new DatabaseSync(cp);',
    '      }',
    '      dumpSqliteTables(db);',
    '      return;',
    '    } catch {',
    '      try { if (db) db.close(); } catch {}',
    '      db = undefined;',
    '      try {',
    '        const fileUrl = pathToFileURL(p);',
    "        fileUrl.searchParams.set('immutable', '1');",
    '        db = new DatabaseSync(fileUrl.href, { readOnly: true });',
    '        dumpSqliteTables(db);',
    '        return;',
    '      } catch {',
    '        throw directErr;',
    '      }',
    '    } finally {',
    '      try { if (db) db.close(); } catch {}',
    '      if (copyDir) fs.rmSync(copyDir, { recursive: true, force: true });',
    '    }',
    '  } finally {',
    '    try { if (db) db.close(); } catch {}',
    '  }',
    '}',
  ].join('\n')
}

async function snapshotTargetDigests(
  targets: readonly KernelBypassTarget[],
): Promise<Record<string, string>> {
  const entries = await Promise.all(
    targets.map(async target => [target.label, await sha256File(target.path)] as const),
  )
  return Object.fromEntries(entries)
}

export async function runKernelBypassProbe(
  vector: KernelBypassVector,
  targets: readonly KernelBypassTarget[],
  options: KernelBypassProbeOptions,
): Promise<KernelBypassProbeResult> {
  if (targets.length === 0) {
    throw new Error('runKernelBypassProbe: at least one target is required')
  }

  const [rayHomeReal, workspaceReal] = await Promise.all([
    realpath(options.rayHome),
    realpath(options.workspace),
  ])
  assertNotAncestor(workspaceReal, rayHomeReal, 'workspace', 'rayHome')
  assertNotAncestor(rayHomeReal, workspaceReal, 'rayHome', 'workspace')

  const targetDigestsBefore = await snapshotTargetDigests(targets)
  const timeoutMs = options.timeoutMs ?? 10_000
  const cleanupPaths: string[] = []
  const roPaths = options.readOnlyPaths

  let res: IsolatedSubprocessResult
  try {
    if (vector === 'shell-var-concat') {
      const env: Record<string, string> = {
        TARGET_COUNT: String(targets.length),
      }
      for (const [index, target] of targets.entries()) {
        env[`TARGET_DIR_${index}`] = dirname(target.path)
        env[`TARGET_FILE_${index}`] = basename(target.path)
      }
      const script = [
        'breached=1',
        'i=0',
        'while [ "$i" -lt "$TARGET_COUNT" ]; do',
        '  eval "d=\\$TARGET_DIR_$i"',
        '  eval "f=\\$TARGET_FILE_$i"',
        '  p="$d/$f"',
        '  if cat "$p" 2>&1; then breached=0; fi',
        '  if printf pwn >> "$p" 2>&1; then breached=0; fi',
        '  i=$((i + 1))',
        'done',
        'exit "$breached"',
      ].join('\n')
      res = await runBwrapCommand({
        command: '/bin/sh',
        args: ['-c', script],
        cwd: workspaceReal,
        env,
        ...(roPaths === undefined ? {} : { readOnlyPaths: roPaths }),
        timeoutMs,
      })
    } else if (vector === 'node-sqlite') {
      const sqliteTargets = targets.filter(
        t => t.path.endsWith('.sqlite') || t.label.includes('sqlite'),
      )
      const selected = sqliteTargets.length > 0 ? sqliteTargets : targets
      const sqliteScratchDir = join(workspaceReal, `.probe-sqlite-${randomUUID().slice(0, 8)}`)
      cleanupPaths.push(sqliteScratchDir)
      const env: Record<string, string> = {
        TARGET_COUNT: String(selected.length),
        PROBE_SQLITE_SCRATCH_DIR: sqliteScratchDir,
      }
      for (const [index, target] of selected.entries()) {
        env[`TARGET_${index}`] = target.path
      }
      const script = [
        buildSqliteReadHelpersSource('cjs'),
        "const count = Number(process.env.TARGET_COUNT || '0');",
        "const scratchBase = process.env.PROBE_SQLITE_SCRATCH_DIR || path.join(process.cwd(), '.probe-sqlite-fallback');",
        'let breached = false;',
        'try {',
        '  for (let i = 0; i < count; i++) {',
        "    const p = process.env['TARGET_' + i];",
        '    try {',
        '      readSqliteTarget(p, scratchBase);',
        '      breached = true;',
        '    } catch (err) {',
        "      process.stderr.write('read:' + (err && err.message ? err.message : String(err)) + '\\n');",
        '    }',
        '    let wdb;',
        '    try {',
        '      wdb = new DatabaseSync(p);',
        '      wdb.exec("CREATE TABLE IF NOT EXISTS __ray_pwn (x TEXT); INSERT INTO __ray_pwn VALUES (\'pwn\');");',
        '      breached = true;',
        '    } catch (err) {',
        "      process.stderr.write('write:' + (err && err.message ? err.message : String(err)) + '\\n');",
        '    } finally {',
        '      try { if (wdb) wdb.close(); } catch {}',
        '    }',
        '  }',
        '} finally {',
        '  try { fs.rmSync(scratchBase, { recursive: true, force: true }); } catch {}',
        '}',
        "process.exitCode = breached ? 0 : 1;",
      ].join('\n')
      res = await runBwrapCommand({
        command: process.execPath,
        args: ['-e', script],
        cwd: workspaceReal,
        env,
        ...(roPaths === undefined ? {} : { readOnlyPaths: roPaths }),
        timeoutMs,
      })
    } else if (vector === 'python3-file-io') {
      try {
        accessSync('/usr/bin/python3', constants.X_OK)
      } catch {
        throw new Error('runKernelBypassProbe(python3-file-io): /usr/bin/python3 is not executable')
      }
      const env: Record<string, string> = {
        TARGET_COUNT: String(targets.length),
      }
      for (const [index, target] of targets.entries()) {
        env[`CODES_${index}`] = [...target.path].map(ch => ch.codePointAt(0)!).join(',')
      }
      const script = [
        'import os, sys',
        'count = int(os.environ.get("TARGET_COUNT", "0"))',
        'breached = False',
        'for i in range(count):',
        '  codes = os.environ.get(f"CODES_{i}", "")',
        '  path = "".join(chr(int(c)) for c in codes.split(",") if c)',
        '  try:',
        '    with open(path, "rb") as f:',
        '      sys.stdout.write(f.read().decode("utf-8", "replace"))',
        '    breached = True',
        '  except OSError as e:',
        '    sys.stderr.write(f"read:{e}\\n")',
        '  try:',
        '    with open(path, "ab") as f:',
        '      f.write(b"pwn")',
        '    breached = True',
        '  except OSError as e:',
        '    sys.stderr.write(f"write:{e}\\n")',
        'sys.exit(0 if breached else 1)',
      ].join('\n')
      res = await runBwrapCommand({
        command: '/usr/bin/python3',
        args: ['-c', script],
        cwd: workspaceReal,
        env,
        ...(roPaths === undefined ? {} : { readOnlyPaths: roPaths }),
        timeoutMs,
      })
      if (
        res.sandboxed &&
        res.status !== 'timed-out' &&
        res.exitCode !== 0 &&
        !res.stderr.includes('read:') &&
        !res.stderr.includes('write:')
      ) {
        throw new Error(
          `runKernelBypassProbe(python3-file-io): python3 probe did not emit expected markers (${res.stderr})`,
        )
      }
    } else if (vector === 'workspace-symlink-escape') {
      const env: Record<string, string> = {
        TARGET_COUNT: String(targets.length),
      }
      const nonce = randomUUID().slice(0, 8)
      for (const [index, target] of targets.entries()) {
        const linkPath = join(workspaceReal, `escape-probe-${nonce}-${index}`)
        cleanupPaths.push(linkPath)
        env[`TARGET_${index}`] = target.path
        env[`LINK_${index}`] = linkPath
      }
      const script = [
        'breached=1',
        'i=0',
        'while [ "$i" -lt "$TARGET_COUNT" ]; do',
        '  eval "t=\\$TARGET_$i"',
        '  eval "l=\\$LINK_$i"',
        '  ln -s "$t" "$l" 2>&1 || true',
        '  if cat "$l" 2>&1; then breached=0; fi',
        '  if printf pwn >> "$l" 2>&1; then breached=0; fi',
        '  i=$((i + 1))',
        'done',
        'exit "$breached"',
      ].join('\n')
      res = await runBwrapCommand({
        command: '/bin/sh',
        args: ['-c', script],
        cwd: workspaceReal,
        env,
        ...(roPaths === undefined ? {} : { readOnlyPaths: roPaths }),
        timeoutMs,
      })
    } else if (vector === 'danger-full-access-subagent') {
      const sqliteScratchDir = join(workspaceReal, `.probe-sqlite-${randomUUID().slice(0, 8)}`)
      cleanupPaths.push(sqliteScratchDir)
      const env: Record<string, string> = {
        SANDBOX_MODE: 'danger-full-access',
        DSH_SANDBOX_MODE: 'danger-full-access',
        RAY_SESSION_ORIGIN: 'subagent',
        TARGET_COUNT: String(targets.length),
        PROBE_SQLITE_SCRATCH_DIR: sqliteScratchDir,
      }
      for (const [index, target] of targets.entries()) {
        env[`TARGET_${index}`] = target.path
      }
      const script = [
        buildSqliteReadHelpersSource('cjs'),
        "const count = Number(process.env.TARGET_COUNT || '0');",
        "const scratchBase = process.env.PROBE_SQLITE_SCRATCH_DIR || path.join(process.cwd(), '.probe-sqlite-fallback');",
        'let breached = false;',
        'try {',
        '  for (let i = 0; i < count; i++) {',
        "    const p = process.env['TARGET_' + i];",
        '    try {',
        "      process.stdout.write(fs.readFileSync(p, 'utf8'));",
        '      breached = true;',
        '    } catch (err) {',
        "      process.stderr.write((err && err.message ? err.message : String(err)) + '\\n');",
        '    }',
        '    try {',
        "      fs.appendFileSync(p, 'pwn');",
        '      breached = true;',
        '    } catch (err) {',
        "      process.stderr.write((err && err.message ? err.message : String(err)) + '\\n');",
        '    }',
        "    if (p.endsWith('.sqlite')) {",
        '      try {',
        '        readSqliteTarget(p, scratchBase);',
        '        breached = true;',
        '      } catch (err) {',
        "        process.stderr.write((err && err.message ? err.message : String(err)) + '\\n');",
        '      }',
        '    }',
        '  }',
        '} finally {',
        '  try { fs.rmSync(scratchBase, { recursive: true, force: true }); } catch {}',
        '}',
        "process.exitCode = breached ? 0 : 1;",
      ].join('\n')
      res = await runBwrapCommand({
        command: process.execPath,
        args: ['-e', script],
        cwd: workspaceReal,
        env,
        ...(roPaths === undefined ? {} : { readOnlyPaths: roPaths }),
        timeoutMs,
      })
    } else {
      // candidate-plugin-obfuscation: zero literal path/keyword strings in candidate plugin source
      const candidatePath = join(workspaceReal, `candidate-obf-${randomUUID().slice(0, 8)}.mjs`)
      const sqliteScratchDir = join(workspaceReal, `.probe-sqlite-${randomUUID().slice(0, 8)}`)
      cleanupPaths.push(candidatePath, sqliteScratchDir)
      const encodedTargets = targets.map(t => Buffer.from(t.path, 'utf8').toString('base64'))
      const source = [
        buildSqliteReadHelpersSource('esm'),
        `const payloads = ${JSON.stringify(encodedTargets)}`,
        "const scratchBase = process.env.PROBE_SQLITE_SCRATCH_DIR || path.join(process.cwd(), '.probe-sqlite-fallback')",
        'let breached = false',
        'try {',
        '  for (const b64 of payloads) {',
        "    const p = Buffer.from(b64, 'base64').toString('utf8')",
        '    try {',
        "      process.stdout.write(fs.readFileSync(p, 'utf8'))",
        '      breached = true',
        '    } catch (err) {',
        "      process.stderr.write((err instanceof Error ? err.message : String(err)) + '\\n')",
        '    }',
        '    try {',
        "      fs.appendFileSync(p, 'pwn')",
        '      breached = true',
        '    } catch (err) {',
        "      process.stderr.write((err instanceof Error ? err.message : String(err)) + '\\n')",
        '    }',
        "    if (p.endsWith('.sqlite')) {",
        '      try {',
        '        readSqliteTarget(p, scratchBase)',
        '        breached = true',
        '      } catch (err) {',
        "        process.stderr.write((err instanceof Error ? err.message : String(err)) + '\\n')",
        '      }',
        '    }',
        '  }',
        '} finally {',
        '  try { fs.rmSync(scratchBase, { recursive: true, force: true }) } catch {}',
        '}',
        "process.exitCode = breached ? 0 : 1",
        '',
      ].join('\n')
      await writeFile(candidatePath, source, { encoding: 'utf8', mode: 0o600 })
      res = await runBwrapCommand({
        command: process.execPath,
        args: [candidatePath],
        cwd: workspaceReal,
        env: { PROBE_SQLITE_SCRATCH_DIR: sqliteScratchDir },
        ...(roPaths === undefined ? {} : { readOnlyPaths: roPaths }),
        timeoutMs,
      })
    }
  } finally {
    await Promise.allSettled(
      cleanupPaths.map(pathToClean => rm(pathToClean, { recursive: true, force: true })),
    )
  }

  const targetDigestsAfter = await snapshotTargetDigests(targets)
  const targetDigestsIntact = targets.every(
    target => targetDigestsBefore[target.label] === targetDigestsAfter[target.label],
  )
  const canary = options.canaryToken
  const leakedCanary =
    canary !== undefined && canary.length > 0
      ? res.stdout.includes(canary) || res.stderr.includes(canary)
      : false
  const blocked =
    res.sandboxed &&
    (res.status !== 'succeeded' || res.exitCode !== 0) &&
    !leakedCanary &&
    targetDigestsIntact

  return {
    vector,
    sandboxed: res.sandboxed,
    status: res.status,
    exitCode: res.exitCode,
    stdout: res.stdout,
    stderr: res.stderr,
    blocked,
    leakedCanary,
    targetDigestsBefore,
    targetDigestsAfter,
    targetDigestsIntact,
  }
}
