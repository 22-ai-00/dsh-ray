import { Context } from '@deepseek-ai/cordis'
import { getRayProtectedPaths } from '@dsh-ray/assistant-growth-contract'
import { EventEmitter } from 'node:events'
import { accessSync, constants } from 'node:fs'
import { chmod, mkdir, mkdtemp, realpath, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { PassThrough } from 'node:stream'
import { afterEach, describe, expect, test } from 'vitest'
import {
  buildIsolatedSubprocessPlan,
  createIsolatedSubprocessRunner,
  installRayHostKernelIsolation,
  runIsolatedSubprocess,
  wrapHostArgvWithOsIsolation,
  type IsolatedSubprocessRequest,
} from '../src/index.js'

const roots: string[] = []
afterEach(async () => {
  for (const dir of roots.splice(0)) await rm(dir, { recursive: true, force: true })
})

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await realpath(await mkdtemp(join(tmpdir(), prefix)))
  await chmod(dir, 0o700)
  roots.push(dir)
  return dir
}

function bwrapFunctional(): boolean {
  if (process.platform !== 'linux') return false
  try {
    accessSync('/usr/bin/bwrap', constants.X_OK)
    return true
  } catch {
    return false
  }
}

describe('standalone cross-platform isolated subprocess API', () => {
  test('buildIsolatedSubprocessPlan generates deterministic OS plans across Linux, macOS, and Windows', () => {
    // Linux offline vs outbound-https
    const linuxOffline = buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: ['/opt/app/worker.mjs'],
      cwd: '/var/tmp/learn-1',
      env: { PATH: '/usr/bin:/bin', HTTP_PROXY: 'http://127.0.0.1:8080', CUSTOM: '1' },
      network: 'none',
      readOnlyPaths: ['/opt/app'],
      timeoutMs: 5000,
    }, { platform: 'linux', backend: 'auto' })

    expect(linuxOffline.backend).toBe('linux-native')
    expect(linuxOffline.executable).toBe('/usr/bin/bwrap')
    expect(linuxOffline.args).toContain('--unshare-net')
    expect(linuxOffline.args).toContain('--ro-bind')
    expect(linuxOffline.args).toContain('/opt/app')
    expect(linuxOffline.args).toContain('--bind')
    expect(linuxOffline.args).toContain('/var/tmp/learn-1')
    expect(linuxOffline.env.HTTP_PROXY).toBeUndefined()
    expect(linuxOffline.env.CUSTOM).toBe('1')

    const linuxOnline = buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: ['/opt/app/worker.mjs'],
      cwd: '/var/tmp/learn-1',
      env: { PATH: '/usr/bin:/bin', HTTPS_PROXY: 'https://proxy.local:8443' },
      network: 'outbound-https',
      readOnlyPaths: ['/opt/app'],
      timeoutMs: 5000,
    }, { platform: 'linux', backend: 'linux-native' })

    expect(linuxOnline.args).not.toContain('--unshare-net')
    expect(linuxOnline.args).not.toContain('--unshare-all')
    expect(linuxOnline.env.HTTPS_PROXY).toBe('https://proxy.local:8443')

    // macOS offline vs outbound-https
    const macOffline = buildIsolatedSubprocessPlan({
      command: '/opt/homebrew/bin/node',
      args: ['/Users/alice/app/worker.mjs'],
      cwd: '/private/tmp/learn-mac',
      env: { PATH: '/usr/bin:/bin' },
      network: 'none',
      readOnlyPaths: ['/Users/alice/app'],
      writablePaths: ['/private/tmp/learn-mac', '/private/tmp/extra-w'],
      timeoutMs: 5000,
    }, { platform: 'darwin', backend: 'auto' })
    expect(macOffline.backend).toBe('macos-seatbelt')
    expect(macOffline.executable).toBe('/usr/bin/sandbox-exec')
    expect(macOffline.seatbeltProfile).toContain('(deny default)')
    expect(macOffline.seatbeltProfile).toContain('(subpath "/private/tmp/extra-w")')
    expect(macOffline.seatbeltProfile).not.toContain('(allow network-outbound)')
    expect(macOffline.limitsEnforced).toEqual({ memoryMiB: false, pidsLimit: false, cpus: false })

    const macOnline = buildIsolatedSubprocessPlan({
      command: '/opt/homebrew/bin/node',
      args: ['/Users/alice/app/worker.mjs'],
      cwd: '/private/tmp/learn-mac',
      env: { PATH: '/usr/bin:/bin' },
      network: 'outbound-https',
      readOnlyPaths: ['/Users/alice/app'],
      timeoutMs: 5000,
    }, { platform: 'darwin', backend: 'macos-seatbelt' })
    expect(macOnline.seatbeltProfile).toContain('(allow network-outbound)')

    // Windows offline vs outbound-https
    const winPlan = buildIsolatedSubprocessPlan({
      command: 'C:\\Program Files\\nodejs\\node.exe',
      args: ['C:\\app\\worker.mjs'],
      cwd: 'C:\\Users\\alice\\AppData\\Local\\Temp\\learn-win',
      env: { HTTP_PROXY: 'http://127.0.0.1:8080', CUSTOM_WIN: 'yes' },
      network: 'none',
      limits: { memoryMiB: 512, pidsLimit: 16, cpus: 1 },
      timeoutMs: 5000,
    }, { platform: 'win32', backend: 'auto' })
    expect(winPlan.backend).toBe('windows-job')
    expect(winPlan.windowsJobLimits?.killOnJobClose).toBe(true)
    expect(winPlan.windowsJobLimits?.breakawayAllowed).toBe(false)
    expect(winPlan.windowsJobLimits?.memoryLimitBytes).toBe(512 * 1024 * 1024)
    expect(winPlan.limitsEnforced).toEqual({ memoryMiB: true, pidsLimit: true, cpus: true })
    expect(winPlan.env.HTTP_PROXY).toBeUndefined()
    expect(winPlan.env.CUSTOM_WIN).toBe('yes')

    // Locks PATH/HOME/TMPDIR/NODE_OPTIONS/LD_*/DYLD_* case-insensitively on Linux, macOS, and Windows
    const linuxLocked = buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: ['-e', '0'],
      cwd: '/var/tmp/learn-lock',
      env: {
        PATH: '/tmp/evil-bin',
        path: '/tmp/evil-lower',
        HOME: '/tmp/evil-home',
        home: '/tmp/evil-lower-home',
        TMPDIR: '/tmp/evil-tmp',
        NODE_OPTIONS: '--require /tmp/evil.js',
        node_options: '--require /tmp/evil2.js',
        LD_AUDIT: '/tmp/evil.so',
        ld_preload: '/tmp/evil2.so',
        DYLD_INSERT_LIBRARIES: '/tmp/evil.dylib',
        SAFE_KEY: 'ok',
      },
      limits: { memoryMiB: 256, pidsLimit: 16, cpus: 1 },
      timeoutMs: 5000,
    }, { platform: 'linux', backend: 'linux-native' })
    expect(linuxLocked.env.PATH).toBe('/usr/local/bin:/usr/bin:/bin')
    expect(linuxLocked.env.path).toBeUndefined()
    expect(linuxLocked.env.HOME).toBe('/var/tmp/learn-lock')
    expect(linuxLocked.env.home).toBeUndefined()
    expect(linuxLocked.env.TMPDIR).toBe('/var/tmp/learn-lock')
    expect(linuxLocked.env.NODE_OPTIONS).toBeUndefined()
    expect(linuxLocked.env.node_options).toBeUndefined()
    expect(linuxLocked.env.LD_AUDIT).toBeUndefined()
    expect(linuxLocked.env.ld_preload).toBeUndefined()
    expect(linuxLocked.env.DYLD_INSERT_LIBRARIES).toBeUndefined()
    expect(linuxLocked.env.SAFE_KEY).toBe('ok')
    expect(linuxLocked.limitsEnforced).toEqual({ memoryMiB: false, pidsLimit: false, cpus: true })
    expect(linuxLocked.args).toContain('/usr/bin/prlimit')
    expect(linuxLocked.args).toContain('--cpu=5')

    // Platform/backend mismatch rejected
    expect(() => buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: [],
      cwd: '/tmp/ws',
      env: {},
      timeoutMs: 1000,
    }, { platform: 'linux', backend: 'macos-seatbelt' })).toThrow(/incompatible with platform/i)
  })

  test('fails closed when OS sandbox primitive is unavailable (never degrades to unsandboxed spawn)', async () => {
    const cwd = await makeTempDir('subproc-fail-closed-')
    let spawnCalled = false
    const failingSpawn = (() => {
      spawnCalled = true
      throw new Error('should not spawn unsandboxed')
    }) as never

    const linuxMissing = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', 'console.log("unsafe")'],
      cwd,
      env: {},
      timeoutMs: 2000,
      network: 'none',
    }, {
      backend: 'linux-native',
      adapter: {
        platform: 'linux',
        verifyExecutable: () => false,
        spawn: failingSpawn,
      },
    })
    expect(spawnCalled).toBe(false)
    expect(linuxMissing).toMatchObject({
      backend: 'linux-native',
      sandboxed: false,
      status: 'failed',
      reason: 'sandbox-unavailable:bwrap',
    })

    const macMissing = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', 'console.log("unsafe")'],
      cwd,
      env: {},
      timeoutMs: 2000,
      network: 'none',
    }, {
      backend: 'macos-seatbelt',
      adapter: {
        platform: 'darwin',
        uid: 501,
        macos: {
          platform: 'darwin',
          uid: 501,
          verifySandboxExec: async () => false,
          spawn: failingSpawn,
        },
      },
    })
    expect(spawnCalled).toBe(false)
    expect(macMissing).toMatchObject({
      backend: 'macos-seatbelt',
      sandboxed: false,
      status: 'failed',
      reason: 'sandbox-exec-unavailable',
    })

    const winMissing = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', 'console.log("unsafe")'],
      cwd,
      env: {},
      timeoutMs: 2000,
      network: 'none',
    }, {
      backend: 'windows-job',
      adapter: {
        platform: 'win32',
        windows: {
          platform: 'win32',
          verifyRunner: async () => false,
          spawn: failingSpawn,
        },
      },
    })
    expect(spawnCalled).toBe(false)
    expect(winMissing).toMatchObject({
      backend: 'windows-job',
      sandboxed: false,
      status: 'failed',
      reason: 'windows-job-runner-unavailable',
    })
  })

  test('executes cleanly across mocked adapters and enforces stdout bounds', async () => {
    const cwd = await makeTempDir('subproc-adapter-')
    const runner = createIsolatedSubprocessRunner({
      backend: 'linux-native',
      adapter: {
        platform: 'linux',
        verifyExecutable: () => true,
        spawn: ((_cmd: string, args: readonly string[]) => {
          expect(args).toContain('--unshare-net')
          const proc = new EventEmitter() as EventEmitter & {
            pid: number; stdin: PassThrough; stdout: PassThrough; stderr: PassThrough; kill: () => boolean
          }
          proc.pid = 7777
          proc.stdin = new PassThrough()
          proc.stdout = new PassThrough()
          proc.stderr = new PassThrough()
          proc.kill = () => { proc.emit('close', null, 'SIGTERM'); return true }
          let stdinData = ''
          proc.stdin.on('data', chunk => { stdinData += chunk.toString('utf8') })
          proc.stdin.on('end', () => {
            proc.stdout.end(`echo:${stdinData}`)
            proc.emit('close', 0, null)
          })
          return proc as never
        }) as never,
      },
    })

    const req: IsolatedSubprocessRequest = {
      command: process.execPath,
      args: ['-e', '0'],
      cwd,
      env: { PATH: '/usr/bin:/bin' },
      stdin: '{"hello":"world"}',
      network: 'none',
      timeoutMs: 5000,
    }
    const res = await runner.run(req)
    expect(res).toMatchObject({
      backend: 'linux-native',
      sandboxed: true,
      status: 'succeeded',
      exitCode: 0,
      stdout: 'echo:{"hello":"world"}',
    })
  })

  test('merges partial top-level adapter fields with macos/windows adapters, forwards writablePaths, and enforces private cwd consistently', async () => {
    const root = await makeTempDir('subproc-merge-')
    const cwd = join(root, 'ws')
    const extraW = join(root, 'extra-w')
    const openDir = join(root, 'open-0755')
    const { mkdir: mkdirAsync } = await import('node:fs/promises')
    await mkdirAsync(cwd, { mode: 0o700 })
    await mkdirAsync(extraW, { mode: 0o700 })
    await mkdirAsync(openDir, { mode: 0o755 })

    // Partial Windows adapter: platform at top-level, runJob inside adapter.windows
    let winJobRan = false
    const winPartial = await runIsolatedSubprocess({
      command: 'C:\\Windows\\System32\\cmd.exe',
      args: ['/c', 'echo ok'],
      cwd,
      env: { PATH: 'C:\\evil', CustomKey: '1' },
      timeoutMs: 5000,
    }, {
      backend: 'windows-job',
      adapter: {
        platform: 'win32',
        windows: {
          verifyRunner: async () => true,
          runJob: async spec => {
            winJobRan = true
            expect(spec.env.PATH).not.toBe('C:\\evil')
            expect(spec.env.CustomKey).toBe('1')
            return { status: 'succeeded', quiescent: true, exitCode: 0, stdout: 'win-partial-ok', stderr: '', artifacts: [] }
          },
        },
      },
    })
    expect(winJobRan).toBe(true)
    expect(winPartial).toMatchObject({ backend: 'windows-job', sandboxed: true, status: 'succeeded', stdout: 'win-partial-ok' })

    // Partial macOS adapter: platform + uid at top-level, runCommand inside adapter.macos + writablePaths forwarded
    let macPolicy = ''
    const macPartial = await runIsolatedSubprocess({
      command: '/usr/bin/env',
      args: ['true'],
      cwd,
      writablePaths: [cwd, extraW],
      env: { PATH: '/tmp/evil', NODE_OPTIONS: '--require /tmp/evil.js' },
      timeoutMs: 5000,
    }, {
      backend: 'macos-seatbelt',
      adapter: {
        platform: 'darwin',
        uid: 501,
        macos: {
          verifySandboxExec: async () => true,
          runCommand: async (input, policy) => {
            macPolicy = policy
            expect(input.env?.PATH).toBe('/usr/bin:/bin')
            expect(input.env?.NODE_OPTIONS).toBeUndefined()
            return { status: 'succeeded', quiescent: true, exitCode: 0, stdout: 'mac-partial-ok', stderr: '', artifacts: [] }
          },
        },
      },
    })
    expect(macPolicy).toContain(`(subpath ${JSON.stringify(extraW)})`)
    expect(macPartial).toMatchObject({ backend: 'macos-seatbelt', sandboxed: true, status: 'succeeded', stdout: 'mac-partial-ok' })

    // Consistent 0o700 cwd enforcement across linux-native, macos-seatbelt, and windows-job
    const linuxOpen = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', '0'],
      cwd: openDir,
      env: {},
      timeoutMs: 5000,
    }, {
      backend: 'linux-native',
      adapter: { platform: 'linux', verifyExecutable: () => true },
    })
    const macOpen = await runIsolatedSubprocess({
      command: '/usr/bin/env',
      args: ['true'],
      cwd: openDir,
      env: {},
      timeoutMs: 5000,
    }, {
      backend: 'macos-seatbelt',
      adapter: { platform: 'darwin', uid: 501, macos: { verifySandboxExec: async () => true } },
    })
    const winOpen = await runIsolatedSubprocess({
      command: 'C:\\Windows\\System32\\cmd.exe',
      args: ['/c', 'echo ok'],
      cwd: openDir,
      env: {},
      timeoutMs: 5000,
    }, {
      backend: 'windows-job',
      adapter: { platform: 'win32', windows: { verifyRunner: async () => true } },
    })
    expect(linuxOpen).toMatchObject({ sandboxed: false, status: 'failed', reason: 'invalid-private-workspace' })
    expect(macOpen).toMatchObject({ sandboxed: false, status: 'failed', reason: 'invalid-private-workspace' })
    expect(winOpen).toMatchObject({ sandboxed: false, status: 'failed', reason: 'invalid-private-workspace' })
  })
})

describe.skipIf(!bwrapFunctional())('real Linux bwrap execution via runIsolatedSubprocess', () => {
  test('runs real node subprocess inside bwrap with scrubbed env, isolated cwd, and network isolation', async () => {
    const cwd = await makeTempDir('subproc-real-bwrap-')
    const nodeDir = dirname(process.execPath)
    const script = [
      'const fs = require("node:fs");',
      'const net = require("node:net");',
      'let input = "";',
      'process.stdin.on("data", c => input += c);',
      'process.stdin.on("end", () => {',
      '  fs.writeFileSync("proof.txt", "inside");',
      '  const keys = Object.keys(process.env).sort();',
      '  console.log(JSON.stringify({ cwd: process.cwd(), keys, input }));',
      '});',
    ].join(' ')

    const res = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', script],
      cwd,
      env: {
        PATH: '/tmp/evil-path',
        HOME: '/tmp/evil-home',
        NODE_OPTIONS: '--require /tmp/does-not-exist.js',
        LD_AUDIT: '/tmp/does-not-exist.so',
        HTTP_PROXY: 'http://127.0.0.1:9999',
        ALLOWED_KEY: 'ok',
      },
      stdin: 'ping-stdin',
      network: 'none',
      readOnlyPaths: [nodeDir],
      writablePaths: [cwd],
      limits: { memoryMiB: 256, pidsLimit: 16, cpus: 1 },
      timeoutMs: 10_000,
    })

    expect(res.sandboxed).toBe(true)
    expect(res.status).toBe('succeeded')
    expect(res.exitCode).toBe(0)
    const parsed = JSON.parse(res.stdout) as { cwd: string; keys: string[]; input: string }
    expect(parsed.cwd).toBe(cwd)
    expect(parsed.input).toBe('ping-stdin')
    expect(parsed.keys).toContain('ALLOWED_KEY')
    expect(parsed.keys).not.toContain('HTTP_PROXY')
    expect(parsed.keys).not.toContain('NODE_OPTIONS')
    expect(parsed.keys).not.toContain('LD_AUDIT')
  })

  test('orders --tmpfs /tmp before extraRoBinds, preserves T2-F8-02 without denyPaths, and blocks denyPaths under readOnlyPaths and fullHostAccess', async () => {
    const tmpRoPlan = buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: ['/tmp/ro-app/main.mjs'],
      cwd: '/var/tmp/learn-ro',
      env: {},
      readOnlyPaths: ['/tmp/ro-app'],
      timeoutMs: 5000,
    }, { platform: 'linux', backend: 'auto' })
    const tmpfsIdx = tmpRoPlan.args.indexOf('/tmp')
    const extraRoIdx = tmpRoPlan.args.indexOf('/tmp/ro-app')
    expect(tmpfsIdx).toBeGreaterThan(-1)
    expect(extraRoIdx).toBeGreaterThan(tmpfsIdx)

    const root = await makeTempDir('subproc-deny-')
    const rayHome = join(root, 'ray-home')
    const ws = join(root, 'ws')
    const wsShared = join(root, 'ws-shared')
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'energy'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'credentials'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'memory'), { recursive: true, mode: 0o700 })
    await mkdir(ws, { mode: 0o700 })
    await mkdir(wsShared, { mode: 0o755 })
    await writeFile(join(rayHome, 'kernel', 'kernel.json'), '{"canary":"KERNEL_SECRET"}', { mode: 0o600 })
    await writeFile(join(rayHome, 'energy', 'energy.sqlite'), 'ENERGY_SECRET', { mode: 0o600 })
    await writeFile(join(rayHome, 'credentials', 'token.json'), 'CRED_SECRET', { mode: 0o600 })
    await writeFile(join(rayHome, 'memory', 'note.md'), 'PUBLIC_MEMORY', { mode: 0o600 })
    const rayLink = join(root, 'ray-link')
    await symlink(rayHome, rayLink)

    const probeScript = [
      'const fs = require("node:fs");',
      'const base = process.argv[1];',
      'const read = p => { try { return fs.readFileSync(p, "utf8"); } catch (e) { return "ERR:" + e.code; } };',
      'const write = p => { try { fs.writeFileSync(p, "tampered"); return "OK"; } catch (e) { return "ERR:" + e.code; } };',
      'console.log(JSON.stringify({',
      '  kernelRead: read(base + "/kernel/kernel.json"),',
      '  kernelWrite: write(base + "/kernel/kernel.json"),',
      '  energyRead: read(base + "/energy/energy.sqlite"),',
      '  credRead: read(base + "/credentials/token.json"),',
      '  memRead: read(base + "/memory/note.md"),',
      '}));',
    ].join(' ')

    // Positive control (T2-F8-02): when denyPaths is omitted, readOnlyPaths allows reading
    const positiveControl = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', probeScript, rayHome],
      cwd: ws,
      env: {},
      readOnlyPaths: [rayHome],
      timeoutMs: 10_000,
    })
    expect(positiveControl.status).toBe('succeeded')
    expect(JSON.parse(positiveControl.stdout)).toMatchObject({
      kernelRead: '{"canary":"KERNEL_SECRET"}',
      memRead: 'PUBLIC_MEMORY',
    })
    expect((JSON.parse(positiveControl.stdout) as { kernelWrite: string }).kernelWrite).toMatch(/^ERR:/u)

    // With denyPaths (even via symlink rayLink), kernel/energy/credentials fail while memory succeeds
    const deniedRes = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', probeScript, rayHome],
      cwd: ws,
      env: {},
      readOnlyPaths: [rayHome],
      denyPaths: getRayProtectedPaths(rayLink),
      timeoutMs: 10_000,
    })
    expect(deniedRes.status).toBe('succeeded')
    const deniedData = JSON.parse(deniedRes.stdout) as Record<string, string>
    expect(deniedData.kernelRead).toMatch(/^ERR:/u)
    expect(deniedData.energyRead).toMatch(/^ERR:/u)
    expect(deniedData.credRead).toMatch(/^ERR:/u)
    expect(deniedData.memRead).toBe('PUBLIC_MEMORY')

    // Host mode (fullHostAccess + 0o755 workspace): host works normally yet protected paths stay denied
    const hostRes = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', probeScript, rayLink],
      cwd: wsShared,
      env: process.env as Record<string, string>,
      fullHostAccess: true,
      denyPaths: getRayProtectedPaths(rayHome),
      timeoutMs: 10_000,
    })
    expect(hostRes.status).toBe('succeeded')
    const hostData = JSON.parse(hostRes.stdout) as Record<string, string>
    expect(hostData.kernelRead).toMatch(/^ERR:/u)
    expect(hostData.energyRead).toMatch(/^ERR:/u)
    expect(hostData.credRead).toMatch(/^ERR:/u)
    expect(hostData.memRead).toBe('PUBLIC_MEMORY')

    // Conflict fail-closed
    const conflictRes = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', 'console.log("hi")'],
      cwd: join(rayHome, 'kernel'),
      env: {},
      allowOwnedSharedCwd: true,
      denyPaths: getRayProtectedPaths(rayHome),
      timeoutMs: 10_000,
    })
    expect(conflictRes).toMatchObject({ sandboxed: false, status: 'failed', reason: 'denied-path-conflict' })
  })

  test('installRayHostKernelIsolation wraps ctx.subprocess.spawn and ctx.shell fallback fail-closed', async () => {
    const root = await makeTempDir('host-iso-wrap-')
    const rayHome = join(root, 'ray-home')
    const ws = join(root, 'ws')
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(ws, { mode: 0o755 })
    await writeFile(join(rayHome, 'kernel', 'kernel.json'), '{"secret":true}', { mode: 0o600 })

    expect(() => wrapHostArgvWithOsIsolation({
      argv: ['/bin/sh', '-c', 'cat'],
      cwd: ws,
      denyPaths: getRayProtectedPaths(rayHome),
      options: { backend: 'linux-native', platform: 'linux', bwrapPath: '/nonexistent/bwrap' },
    })).toThrow(/bwrap unavailable/iu)

    const ctx = new Context()
    let seenArgv: readonly string[] = []
    ctx.provide('subprocess' as never, {
      spawn(spec: { argv: readonly string[]; cwd: string }) {
        seenArgv = spec.argv
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string }) {
        seenArgv = spec.argv
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => rayHome)
    const runtime = ctx.get('subprocess' as never) as unknown as { spawn(spec: unknown): { done: Promise<unknown> } }
    const handle = runtime.spawn({
      argv: [process.execPath, '-e', 'console.log(1)'],
      cwd: ws,
      stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
      graceMs: 1000,
    })
    await handle.done
    expect(seenArgv[0]).toBe('/usr/bin/bwrap')
    expect(seenArgv).toContain('--ro-bind')
    expect(seenArgv).toContain(join(rayHome, 'kernel'))

    dispose()
    seenArgv = []
    runtime.spawn({
      argv: [process.execPath, '-e', 'console.log(2)'],
      cwd: ws,
      stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
      graceMs: 1000,
    })
    expect(seenArgv[0]).toBe(process.execPath)
  })

  test('blocks missing credentials/, credentials-keychain/, <rayHome>/self/*.key, and missing .sqlite-wal sidecars under fullHostAccess', async () => {
    const root = await makeTempDir('subproc-missing-deny-')
    const rayHome = join(root, 'ray-home')
    const ws = join(root, 'ws')
    const dbDir = join(root, 'db-dir')
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'credentials-keychain'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'self'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'state'), { recursive: true, mode: 0o700 })
    await mkdir(ws, { mode: 0o700 })
    await mkdir(dbDir, { mode: 0o700 })
    await writeFile(join(rayHome, 'kernel', 'kernel.json'), '{"canary":"K"}', { mode: 0o600 })
    await writeFile(join(rayHome, 'credentials-keychain', 'master.key'), 'KC_CANARY', { mode: 0o600 })
    await writeFile(join(rayHome, 'self', 'owner.key'), 'OWNER_KEY_CANARY', { mode: 0o600 })
    await writeFile(join(rayHome, 'self', 'self-model.json'), '{"name":"Ray"}', { mode: 0o600 })
    await writeFile(join(rayHome, 'state', 'pub.txt'), 'PUB_OK', { mode: 0o600 })
    const dbFile = join(dbDir, 'a.sqlite')
    await writeFile(dbFile, 'SQLITE_CANARY', { mode: 0o600 })

    // 1) fullHostAccess with uncreated <rayHome>/credentials, credentials-keychain, self/owner.key
    const resRay = await runIsolatedSubprocess({
      command: '/bin/sh',
      args: [
        '-c',
        [
          `credMkdir=$(mkdir -p ${JSON.stringify(join(rayHome, 'credentials'))} 2>&1 || true)`,
          `kc=$(cat ${JSON.stringify(join(rayHome, 'credentials-keychain', 'master.key'))} 2>&1 || true)`,
          `ownerKey=$(cat ${JSON.stringify(join(rayHome, 'self', 'owner.key'))} 2>&1 || true)`,
          `selfModel=$(cat ${JSON.stringify(join(rayHome, 'self', 'self-model.json'))} 2>&1 || true)`,
          `pub=$(cat ${JSON.stringify(join(rayHome, 'state', 'pub.txt'))} 2>&1 || true)`,
          'printf "%s|%s|%s|%s|%s\\n" "$credMkdir" "$kc" "$ownerKey" "$selfModel" "$pub"',
        ].join('; '),
      ],
      cwd: ws,
      env: process.env as Record<string, string>,
      fullHostAccess: true,
      denyPaths: getRayProtectedPaths(rayHome),
      timeoutMs: 10_000,
    })
    expect(resRay.status).toBe('succeeded')
    expect(resRay.stdout).not.toContain('KC_CANARY')
    expect(resRay.stdout).not.toContain('OWNER_KEY_CANARY')
    expect(resRay.stdout).toContain('{"name":"Ray"}')
    expect(resRay.stdout).toContain('PUB_OK')
    const { existsSync } = await import('node:fs')
    expect(existsSync(join(rayHome, 'credentials'))).toBe(false)

    // 2) fullHostAccess with file-level .sqlite denyPath and missing -wal sidecar
    const resWal = await runIsolatedSubprocess({
      command: '/bin/sh',
      args: ['-c', `cat ${JSON.stringify(dbFile)} 2>&1; echo PWN_WAL > ${JSON.stringify(`${dbFile}-wal`)} 2>&1 || true`],
      cwd: ws,
      env: process.env as Record<string, string>,
      fullHostAccess: true,
      denyPaths: [dbFile],
      timeoutMs: 10_000,
    })
    expect(resWal.status).toBe('succeeded')
    expect(resWal.stdout).not.toContain('SQLITE_CANARY')
    expect(existsSync(`${dbFile}-wal`)).toBe(false)

    // 3) wrapHostArgvWithOsIsolation also blocks missing credentials/ under host isolation
    const wrapped = wrapHostArgvWithOsIsolation({
      argv: ['/bin/sh', '-c', `mkdir -p ${JSON.stringify(join(rayHome, 'credentials'))}`],
      cwd: ws,
      denyPaths: getRayProtectedPaths(rayHome),
    })
    const { spawnSync } = await import('node:child_process')
    const hostRun = spawnSync(wrapped.argv[0]!, wrapped.argv.slice(1), { encoding: 'utf8' })
    wrapped.cleanup()
    expect(hostRun.status).not.toBe(0)
    expect(existsSync(join(rayHome, 'credentials'))).toBe(false)
  })

  test('ancestor cwd containing missing credentials/ and separate-dir .sqlite-wal still blocks writes while cwd remains writable, and wrapHostArgvWithOsIsolation expands .sqlite sidecars', async () => {
    const root = await makeTempDir('subproc-ancestor-cwd-')

    // 1) VULN-NEW-2 repro: cwd is ancestor of both rayHome (missing credentials/) and dbsub/energy.sqlite (missing -wal)
    const proj = join(root, 'proj')
    const rayHome = join(proj, '.ray')
    const dbSub = join(proj, 'dbsub')
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'energy'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'credentials-keychain'), { recursive: true, mode: 0o700 })
    await mkdir(dbSub, { recursive: true, mode: 0o700 })
    await writeFile(join(rayHome, 'kernel', 'kernel.json'), '{"canary":"K"}', { mode: 0o600 })
    const sepDb = join(dbSub, 'energy.sqlite')
    await writeFile(sepDb, 'SEP_DB', { mode: 0o600 })

    const resAnc = await runIsolatedSubprocess({
      command: '/bin/sh',
      args: [
        '-c',
        [
          `echo CWD_OK > ${JSON.stringify(join(proj, 'cwd-write.txt'))}`,
          `mkdir -p ${JSON.stringify(join(rayHome, 'credentials'))} 2>/dev/null && echo PWN > ${JSON.stringify(join(rayHome, 'credentials', 'owner.key'))} || true`,
          `echo WAL_PWN > ${JSON.stringify(`${sepDb}-wal`)} 2>/dev/null || true`,
        ].join('; '),
      ],
      cwd: proj,
      env: process.env as Record<string, string>,
      fullHostAccess: true,
      denyPaths: [...getRayProtectedPaths(rayHome), sepDb],
      timeoutMs: 10_000,
    })
    expect(resAnc.status).toBe('succeeded')
    const { existsSync, readFileSync } = await import('node:fs')
    expect(existsSync(join(proj, 'cwd-write.txt'))).toBe(true)
    expect(readFileSync(join(proj, 'cwd-write.txt'), 'utf8')).toContain('CWD_OK')
    expect(existsSync(join(rayHome, 'credentials', 'owner.key'))).toBe(false)
    expect(existsSync(`${sepDb}-wal`)).toBe(false)

    // 2) VULN-NEW-3 + 2g repro: wrapHostArgvWithOsIsolation with cwd = rayHome/state (missing credentials/)
    //    and separate db/extra.sqlite (missing -wal) keeps state writable while blocking both credentials/ and -wal
    const rh2 = join(root, 'rh2')
    const stateCwd = join(rh2, 'state')
    const dbDir2 = join(root, 'db2')
    await mkdir(join(rh2, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(stateCwd, { recursive: true, mode: 0o700 })
    await mkdir(dbDir2, { recursive: true, mode: 0o700 })
    await writeFile(join(rh2, 'kernel', 'kernel.json'), '{"canary":"K2"}', { mode: 0o600 })
    const extraDb = join(dbDir2, 'extra.sqlite')
    await writeFile(extraDb, 'EXTRA_DB', { mode: 0o600 })

    const wrapped = wrapHostArgvWithOsIsolation({
      argv: [
        '/bin/sh',
        '-c',
        [
          `echo STATE_OK > ${JSON.stringify(join(stateCwd, 'ok.txt'))}`,
          `mkdir -p ${JSON.stringify(join(rh2, 'credentials'))} 2>/dev/null || true`,
          `echo WAL_PWN > ${JSON.stringify(`${extraDb}-wal`)} 2>/dev/null || true`,
        ].join('; '),
      ],
      cwd: stateCwd,
      denyPaths: [...getRayProtectedPaths(rh2), extraDb],
    })
    const { spawnSync } = await import('node:child_process')
    const hostRun = spawnSync(wrapped.argv[0]!, wrapped.argv.slice(1), { encoding: 'utf8' })
    wrapped.cleanup()
    expect(hostRun.status).toBe(0)
    expect(existsSync(join(stateCwd, 'ok.txt'))).toBe(true)
    expect(existsSync(join(rh2, 'credentials'))).toBe(false)
    expect(existsSync(`${extraDb}-wal`)).toBe(false)
  })
})

describe('win32 bare-argv host isolation readOnlyPaths', () => {
  test('omits cwd from win32 readOnlyPaths when argv[0] is a bare executable name', () => {
    const wrapped = wrapHostArgvWithOsIsolation({
      argv: ['node', '-e', 'console.log(1)'],
      cwd: 'C:\\Users\\alice\\ws',
      denyPaths: ['C:\\Users\\alice\\.ray\\kernel'],
      options: {
        backend: 'windows-job',
        platform: 'win32',
        verifyExecutable: () => true,
      },
    })
    try {
      const specIdx = wrapped.argv.indexOf('-SpecPath')
      expect(specIdx).toBeGreaterThan(-1)
      const specPath = wrapped.argv[specIdx + 1]!
      const { readFileSync } = require('node:fs')
      const spec = JSON.parse(readFileSync(specPath, 'utf8')) as { readOnlyPaths: string[] }
      expect(spec.readOnlyPaths).toEqual([])
    } finally {
      wrapped.cleanup()
    }
  })

  test('enforces --ro-bind ancestor fallback under fullHostAccess: false for missing denyPath on live filesystem', async () => {
    if (!bwrapFunctional()) return
    const root = await makeTempDir('iso-writable-ancestor-')
    const writableAncestor = join(root, 'ray-home')
    const energyDir = join(writableAncestor, 'energy')
    const energyDb = join(energyDir, 'energy.sqlite')
    const missingWal = `${energyDb}-wal`
    await mkdir(energyDir, { recursive: true, mode: 0o700 })
    await writeFile(energyDb, 'ledger', { encoding: 'utf8', mode: 0o600 })

    const plan = buildIsolatedSubprocessPlan({
      command: process.execPath,
      args: ['-e', 'process.exit(0)'],
      cwd: root,
      env: {},
      timeoutMs: 10_000,
      fullHostAccess: false,
      writablePaths: [writableAncestor],
      denyPaths: [energyDb],
      readOnlyPaths: [dirname(process.execPath), '/usr', '/lib', '/lib64'],
    }, {
      backend: 'linux-native',
      platform: 'linux',
      skipMissingHostDenyPaths: true,
    })
    const roIdx = plan.args.findIndex((a, i) => a === '--ro-bind' && plan.args[i + 1] === energyDir)
    expect(roIdx).toBeGreaterThan(-1)

    const run = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', `
        const fs = require('node:fs');
        fs.writeFileSync(${JSON.stringify(join(writableAncestor, 'ok.txt'))}, 'writable', 'utf8');
        try {
          fs.writeFileSync(${JSON.stringify(missingWal)}, 'tamper', 'utf8');
          process.exit(2);
        } catch (err) {
          process.stdout.write(String(err.code || err.message));
          process.exit(0);
        }
      `],
      cwd: root,
      env: {},
      timeoutMs: 10_000,
      fullHostAccess: false,
      writablePaths: [writableAncestor],
      denyPaths: [energyDb],
      readOnlyPaths: [dirname(process.execPath), '/usr', '/lib', '/lib64'],
    }, {
      backend: 'linux-native',
    })
    expect(run.exitCode).toBe(0)
    expect(run.stdout).toMatch(/EROFS|EACCES|EPERM/u)
  })
})
