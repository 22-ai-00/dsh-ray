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
  resolveUnifiedDenyPaths,
  runIsolatedSubprocess,
  runIsolatedSubprocessSync,
  wrapHostArgvWithOsIsolation,
  type IsolatedSubprocessRequest,
} from '../src/index.js'

const roots: string[] = []
afterEach(async () => {
  for (const dir of roots.splice(0)) await rm(dir, { recursive: true, force: true })
})

function bwrapFixtureParent(): string {
  const value = tmpdir()
  if (process.platform === 'linux' && (value === '/tmp' || value.startsWith('/tmp/'))) {
    try {
      accessSync('/var/tmp', constants.W_OK | constants.X_OK)
      return '/var/tmp'
    } catch {
      return value
    }
  }
  return value
}

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await realpath(await mkdtemp(join(bwrapFixtureParent(), prefix)))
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
    expect(linuxOffline.env.CUSTOM).toBeUndefined()

    const linuxWithExtraEnv = buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: ['/opt/app/worker.mjs'],
      cwd: '/var/tmp/learn-1',
      env: { PATH: '/usr/bin:/bin', HTTP_PROXY: 'http://127.0.0.1:8080', CUSTOM: '1' },
      network: 'none',
      readOnlyPaths: ['/opt/app'],
      extraAllowedEnvKeys: ['CUSTOM'],
      timeoutMs: 5000,
    }, { platform: 'linux', backend: 'auto' })
    expect(linuxWithExtraEnv.env.CUSTOM).toBe('1')
    expect(linuxWithExtraEnv.env.HTTP_PROXY).toBeUndefined()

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
    expect(winPlan.env.CUSTOM_WIN).toBeUndefined()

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
    expect(linuxLocked.env.SAFE_KEY).toBeUndefined()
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
            expect(spec.env.CustomKey).toBeUndefined()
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
    expect(parsed.keys).not.toContain('ALLOWED_KEY')
    expect(parsed.keys).not.toContain('HTTP_PROXY')
    expect(parsed.keys).not.toContain('NODE_OPTIONS')
    expect(parsed.keys).not.toContain('LD_AUDIT')

    const resExtra = await runIsolatedSubprocess({
      command: process.execPath,
      args: ['-e', script],
      cwd,
      env: {
        ALLOWED_FLAG: 'ok',
        ALLOWED_KEY: 'blocked-by-secret-pattern',
        OPENAI_API_KEY: 'sk-secret',
      },
      extraAllowedEnvKeys: ['ALLOWED_FLAG', 'ALLOWED_KEY'],
      stdin: 'ping-extra',
      network: 'none',
      readOnlyPaths: [nodeDir],
      writablePaths: [cwd],
      timeoutMs: 10_000,
    })
    const parsedExtra = JSON.parse(resExtra.stdout) as { keys: string[] }
    expect(parsedExtra.keys).toContain('ALLOWED_FLAG')
    expect(parsedExtra.keys).not.toContain('ALLOWED_KEY')
    expect(parsedExtra.keys).not.toContain('OPENAI_API_KEY')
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

  test('runIsolatedSubprocess(fullHostAccess: true) blocks nested missing deny paths inside writablePaths with zero host residue', async () => {
    if (!bwrapFunctional()) return
    const root = await makeTempDir('subproc-nested-missing-')
    const ws = join(root, 'ws')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    const nestedMissingDb = join(ws, 'nested-nonexistent', 'sub.sqlite')
    const nestedMissingWal = `${nestedMissingDb}-wal`

    const res = await runIsolatedSubprocess({
      command: process.execPath,
      args: [
        '-e',
        `const fs = require('node:fs'); fs.writeFileSync(${JSON.stringify(join(ws, 'ok.txt'))}, 'ok'); try { fs.mkdirSync(${JSON.stringify(join(ws, 'nested-nonexistent'))}, { recursive: true }); fs.writeFileSync(${JSON.stringify(nestedMissingWal)}, 'PWN'); console.log('WROTE'); } catch (e) { console.log('BLOCKED:' + e.code); }`,
      ],
      cwd: ws,
      env: process.env as Record<string, string>,
      fullHostAccess: true,
      writablePaths: [ws],
      denyPaths: [nestedMissingDb],
      timeoutMs: 10_000,
    })

    expect(res.status).toBe('succeeded')
    expect(res.stdout.trim()).toMatch(/^BLOCKED:(?:EEXIST|EACCES|EROFS|EPERM)$/u)
    const { existsSync } = await import('node:fs')
    expect(existsSync(join(ws, 'ok.txt'))).toBe(true)
    expect(existsSync(join(ws, 'nested-nonexistent'))).toBe(false)
    expect(existsSync(nestedMissingWal)).toBe(false)
  })

  test('direct buildIsolatedSubprocessPlan(fullHostAccess: true) executes cleanly on Linux without maskDirPath or /var/empty', async () => {
    if (!bwrapFunctional()) return
    const root = await makeTempDir('subproc-direct-plan-')
    const ws = join(root, 'ws')
    const secretDir = join(root, '.ssh')
    const dshHome = join(root, '.dsh')
    const outsideDir = join(root, 'outside')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(secretDir, { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(outsideDir, { recursive: true, mode: 0o700 })
    await writeFile(join(secretDir, 'id_ed25519'), 'SSH_KEY_CANARY', { mode: 0o600 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'API_KEY: SECRET_CANARY', { mode: 0o600 })

    const plan = buildIsolatedSubprocessPlan({
      command: process.execPath,
      args: [
        '-e',
        [
          'const fs = require("node:fs");',
          'const out = {};',
          `try { out.ssh = fs.readFileSync(${JSON.stringify(join(secretDir, 'id_ed25519'))}, "utf8"); } catch (e) { out.sshErr = e.code; }`,
          `try { out.cred = fs.readFileSync(${JSON.stringify(join(dshHome, '.credentials.yaml'))}, "utf8"); } catch (e) { out.credErr = e.code; }`,
          `try { fs.writeFileSync(${JSON.stringify(join(outsideDir, 'escape.txt'))}, "x"); out.wrote = true; } catch (e) { out.writeErr = e.code; }`,
          'console.log(JSON.stringify(out));',
        ].join(' '),
      ],
      cwd: ws,
      env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
      fullHostAccess: true,
      denyPaths: [secretDir, join(dshHome, '.credentials.yaml'), join(root, 'missing-dir-not-on-host')],
      timeoutMs: 10_000,
    }, { backend: 'linux-native', platform: 'linux' })

    const { spawnSync } = await import('node:child_process')
    const run = spawnSync(plan.executable, [...plan.args], {
      cwd: plan.cwd,
      env: plan.env,
      encoding: 'utf8',
      timeout: 15_000,
    })
    plan.cleanup?.()
    expect(run.status).toBe(0)
    const parsed = JSON.parse(run.stdout) as Record<string, unknown>
    expect(parsed['ssh']).toBeUndefined()
    expect(['EACCES', 'ENOENT', 'EPERM']).toContain(parsed['sshErr'])
    expect(parsed['cred'] === '' || ['EACCES', 'EPERM', 'ENOENT'].includes(String(parsed['credErr']))).toBe(true)
    expect(parsed['wrote']).toBeUndefined()
    expect(parsed['writeErr']).toBe('EROFS')
  })

  test('direct buildIsolatedSubprocessPlan(fullHostAccess: true) avoids EROFS crash when cwd != writablePaths and leaves zero host residue via plan.cleanup()', async () => {
    if (!bwrapFunctional()) return
    const root = await makeTempDir('subproc-direct-edge-')
    const ws1 = join(root, 'ws1')
    const ws2 = join(root, 'ws2')
    await mkdir(ws1, { recursive: true, mode: 0o700 })
    await mkdir(ws2, { recursive: true, mode: 0o700 })

    // 1) cwd (ws2) != writablePaths ([ws1]) with missing deny file inside ws2 must NOT crash bwrap with EROFS
    const missingInWs2 = join(ws2, 'missing-in-cwd.sqlite')
    const { spawnSync } = await import('node:child_process')
    const { existsSync, readdirSync } = await import('node:fs')
    const planCrossCwd = buildIsolatedSubprocessPlan({
      command: process.execPath,
      args: [
        '-e',
        [
          'const fs = require("node:fs");',
          'const out = {};',
          `fs.writeFileSync(${JSON.stringify(join(ws1, 'ws1-ok.txt'))}, "OK");`,
          `try { fs.writeFileSync(${JSON.stringify(join(ws2, 'ws2-pwn.txt'))}, "PWN"); out.ws2Wrote = true; } catch (e) { out.ws2Err = e.code; }`,
          'console.log(JSON.stringify(out));',
        ].join(' '),
      ],
      cwd: ws2,
      env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
      fullHostAccess: true,
      writablePaths: [ws1],
      denyPaths: [missingInWs2],
      timeoutMs: 10_000,
    }, { backend: 'linux-native', platform: 'linux' })
    try {
      const run1 = spawnSync(planCrossCwd.executable, [...planCrossCwd.args], {
        cwd: planCrossCwd.cwd,
        env: planCrossCwd.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      expect(run1.status).toBe(0)
      const out1 = JSON.parse(run1.stdout) as Record<string, unknown>
      expect(out1['ws2Wrote']).toBeUndefined()
      expect(out1['ws2Err']).toBe('EROFS')
      expect(existsSync(join(ws1, 'ws1-ok.txt'))).toBe(true)
      expect(existsSync(missingInWs2)).toBe(false)
    } finally {
      planCrossCwd.cleanup?.()
    }

    // 2) Missing and nested missing deny paths inside writablePaths ([ws1]) are blocked inside bwrap and leave ZERO host residue after plan.cleanup()
    const missingDirectDb = join(ws1, 'missing-direct.sqlite')
    const missingDirectWal = `${missingDirectDb}-wal`
    const nestedMissingDb = join(ws1, 'no-such-dir', 'sub.sqlite')
    const planInWritable = buildIsolatedSubprocessPlan({
      command: process.execPath,
      args: [
        '-e',
        [
          'const fs = require("node:fs");',
          'const out = {};',
          `try { fs.writeFileSync(${JSON.stringify(missingDirectDb)}, "PWN"); out.dbWrote = true; } catch (e) { out.dbErr = e.code; }`,
          `try { fs.writeFileSync(${JSON.stringify(missingDirectWal)}, "PWN"); out.walWrote = true; } catch (e) { out.walErr = e.code; }`,
          `try { fs.mkdirSync(${JSON.stringify(join(ws1, 'no-such-dir'))}, { recursive: true }); fs.writeFileSync(${JSON.stringify(nestedMissingDb)}, "PWN"); out.nestedWrote = true; } catch (e) { out.nestedErr = e.code; }`,
          'console.log(JSON.stringify(out));',
        ].join(' '),
      ],
      cwd: ws1,
      env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
      fullHostAccess: true,
      writablePaths: [ws1],
      denyPaths: [missingDirectDb, nestedMissingDb],
      timeoutMs: 10_000,
    }, { backend: 'linux-native', platform: 'linux' })
    try {
      const run2 = spawnSync(planInWritable.executable, [...planInWritable.args], {
        cwd: planInWritable.cwd,
        env: planInWritable.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      expect(run2.status).toBe(0)
      const out2 = JSON.parse(run2.stdout) as Record<string, unknown>
      expect(out2['dbWrote']).toBeUndefined()
      expect(out2['walWrote']).toBeUndefined()
      expect(out2['nestedWrote']).toBeUndefined()
    } finally {
      planInWritable.cleanup?.()
    }
    expect(existsSync(missingDirectDb)).toBe(false)
    expect(existsSync(missingDirectWal)).toBe(false)
    expect(existsSync(join(ws1, 'no-such-dir'))).toBe(false)
    expect(readdirSync(ws1)).toEqual(['ws1-ok.txt'])
  })

  test('widens .sqlite3/.db sidecars, passes macOS extraAllowedEnvKeys/fullHostAccess, excludes selective deny paths, and runs runIsolatedSubprocessSync', async () => {
    const stateDir = await makeTempDir('sqlite-parity-')
    const alphaDb = join(stateDir, 'alpha.sqlite3')
    const betaDb = join(stateDir, 'beta.DB')
    const linuxPlan = buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: ['-e', 'console.log(1)'],
      cwd: stateDir,
      env: {},
      denyPaths: [alphaDb, betaDb],
      timeoutMs: 5_000,
    }, { backend: 'linux-native', platform: 'linux', maskDirPath: '/var/empty', maskFilePath: '/dev/null' })
    try {
      expect(linuxPlan.denyPaths).toEqual(expect.arrayContaining([
        alphaDb,
        `${alphaDb}-wal`,
        `${alphaDb}-shm`,
        `${alphaDb}-journal`,
        betaDb,
        `${betaDb}-wal`,
        `${betaDb}-shm`,
        `${betaDb}-journal`,
      ]))
      expect(linuxPlan.args).toContain(`${alphaDb}-wal`)
      expect(linuxPlan.args).toContain(`${betaDb}-shm`)
    } finally {
      linuxPlan.cleanup?.()
    }

    const macPlan = buildIsolatedSubprocessPlan({
      command: '/usr/bin/node',
      args: ['-e', 'console.log(1)'],
      cwd: '/private/tmp/ws-mac-parity',
      env: {
        PATH: '/opt/custom/bin:/usr/bin:/bin',
        CUSTOM_FLAG: 'yes',
        OPENAI_API_KEY: 'must-drop',
      },
      fullHostAccess: true,
      extraAllowedEnvKeys: ['CUSTOM_FLAG', 'OPENAI_API_KEY'],
      denyPaths: ['/private/tmp/protected.sqlite3'],
      timeoutMs: 5_000,
    }, { backend: 'macos-seatbelt', platform: 'darwin' })
    expect(macPlan.env.CUSTOM_FLAG).toBe('yes')
    expect(macPlan.env.OPENAI_API_KEY).toBeUndefined()
    expect(macPlan.env.PATH).toContain('/opt/custom/bin')
    expect(macPlan.denyPaths).toContain('/private/tmp/protected.sqlite3-wal')

    const codexAuth = '/tmp/fake-home/.codex/auth.json'
    const resolved = resolveUnifiedDenyPaths({
      homeDir: '/tmp/fake-home',
      dshHome: '/tmp/fake-dsh',
      rayHome: '/tmp/fake-ray',
      platform: 'linux',
      excludePaths: [codexAuth],
    })
    expect(resolved.denyPaths).not.toContain(codexAuth)
    expect(resolved.denyPaths).toContain('/tmp/fake-home/.ssh')
    expect(resolved.denyPaths).toContain('/tmp/fake-dsh/.credentials.yaml')

    const emptySync = runIsolatedSubprocessSync({
      command: process.execPath,
      args: ['-e', 'console.log(1)'],
      cwd: await makeTempDir('sync-fail-closed-'),
      env: {},
      denyPaths: [],
      requireDenyPaths: true,
      timeoutMs: 5_000,
    })
    expect(emptySync.sandboxed).toBe(false)
    expect(emptySync.status).toBe('failed')

    // Cross-platform DI parity: requireDenyPaths: true and fullHostAccess: true with empty/omitted denyPaths fail closed on ALL 3 backends
    const parityDir = await makeTempDir('deny-parity-')
    let paritySpawnCalled = false
    const noSpawn = (() => {
      paritySpawnCalled = true
      throw new Error('must not spawn when denyPaths is empty')
    }) as never

    for (const [denyInput, flag] of [
      [[], { requireDenyPaths: true }],
      [undefined, { requireDenyPaths: true }],
      [[], { fullHostAccess: true }],
    ] as const) {
      const linuxFail = await runIsolatedSubprocess({
        command: process.execPath,
        args: ['-e', '0'],
        cwd: parityDir,
        env: {},
        ...(denyInput !== undefined ? { denyPaths: denyInput } : {}),
        ...flag,
        timeoutMs: 5_000,
      }, {
        backend: 'linux-native',
        adapter: {
          platform: 'linux',
          verifyExecutable: () => true,
          probeUserns: () => ({ available: true, usernsSupported: true, bwrapPath: '/usr/bin/bwrap' }),
          spawn: noSpawn,
        },
      })
      expect(linuxFail).toMatchObject({ backend: 'linux-native', sandboxed: false, status: 'failed', exitCode: null, reason: 'empty-deny-paths' })

      const macFail = await runIsolatedSubprocess({
        command: '/usr/bin/env',
        args: ['true'],
        cwd: parityDir,
        env: {},
        ...(denyInput !== undefined ? { denyPaths: denyInput } : {}),
        ...flag,
        timeoutMs: 5_000,
      }, {
        backend: 'macos-seatbelt',
        adapter: {
          platform: 'darwin',
          uid: 501,
          macos: {
            platform: 'darwin',
            uid: 501,
            verifySandboxExec: async () => true,
            spawn: noSpawn,
            runCommand: noSpawn,
          },
        },
      })
      expect(macFail).toMatchObject({ backend: 'macos-seatbelt', sandboxed: false, status: 'failed', exitCode: null, reason: 'empty-deny-paths' })

      const winFail = await runIsolatedSubprocess({
        command: 'C:\\Windows\\System32\\cmd.exe',
        args: ['/c', 'echo blocked'],
        cwd: parityDir,
        env: {},
        ...(denyInput !== undefined ? { denyPaths: denyInput } : {}),
        ...flag,
        timeoutMs: 5_000,
      }, {
        backend: 'windows-job',
        adapter: {
          platform: 'win32',
          windows: {
            platform: 'win32',
            verifyRunner: async () => true,
            spawn: noSpawn,
            runJob: noSpawn,
          },
        },
      })
      expect(winFail).toMatchObject({ backend: 'windows-job', sandboxed: false, status: 'failed', exitCode: null, reason: 'empty-deny-paths' })
    }
    expect(paritySpawnCalled).toBe(false)

    // Cross-platform DI tests for runIsolatedSubprocessSync on windows-job (-Passthrough + buildWindowsHostRunnerEnv)
    const winUnavailable = runIsolatedSubprocessSync({
      command: 'C:\\Windows\\System32\\cmd.exe',
      args: ['/c', 'echo ok'],
      cwd: 'C:\\Users\\alice\\ws',
      env: {},
      denyPaths: ['C:\\Users\\alice\\.ray\\kernel'],
      requireDenyPaths: true,
      timeoutMs: 5_000,
    }, {
      backend: 'windows-job',
      adapter: {
        platform: 'win32',
        verifyExecutable: () => false,
        spawnSync: noSpawn,
      },
    })
    expect(winUnavailable).toMatchObject({
      backend: 'windows-job',
      sandboxed: false,
      status: 'failed',
      reason: 'windows-job-runner-unavailable',
    })
    expect(paritySpawnCalled).toBe(false)

    const { readFileSync: readSync } = await import('node:fs')
    let seenArgs: readonly string[] = []
    let seenEnv: NodeJS.ProcessEnv | undefined
    let seenSpecControlOnStdin: boolean | undefined
    let seenSpecDenyPaths: readonly string[] | undefined
    const winSyncOk = runIsolatedSubprocessSync({
      command: 'C:\\Windows\\System32\\cmd.exe',
      args: ['/c', 'echo win-sync-ok'],
      cwd: 'C:\\Users\\alice\\ws',
      env: { NODE_OPTIONS: '--require evil.js', OPENAI_API_KEY: 'sk-secret', PUBLIC_FLAG: 'yes' },
      extraAllowedEnvKeys: ['PUBLIC_FLAG', 'OPENAI_API_KEY'],
      denyPaths: ['C:\\Users\\alice\\.ray\\kernel'],
      requireDenyPaths: true,
      timeoutMs: 5_000,
    }, {
      backend: 'windows-job',
      adapter: {
        platform: 'win32',
        verifyExecutable: () => true,
        spawnSync: ((_cmd: string, args: readonly string[], opts?: { env?: NodeJS.ProcessEnv }) => {
          seenArgs = args
          seenEnv = opts?.env
          const specIdx = args.indexOf('-SpecPath')
          const specPath = specIdx >= 0 ? String(args[specIdx + 1]) : ''
          const parsedSpec = JSON.parse(readSync(specPath, 'utf8')) as {
            controlOnStdin?: boolean
            denyPaths?: string[]
            env?: Record<string, string>
          }
          seenSpecControlOnStdin = parsedSpec.controlOnStdin
          seenSpecDenyPaths = parsedSpec.denyPaths
          expect(parsedSpec.env?.PUBLIC_FLAG).toBe('yes')
          expect(parsedSpec.env?.OPENAI_API_KEY).toBeUndefined()
          expect(parsedSpec.env?.NODE_OPTIONS).toBeUndefined()
          expect(opts?.env?.TEMP).toBe(dirname(specPath))
          expect(opts?.env?.TMP).toBe(dirname(specPath))
          return {
            pid: 1234,
            output: [null, Buffer.from('win-sync-ok\n'), Buffer.from('')],
            stdout: Buffer.from('win-sync-ok\n'),
            stderr: Buffer.from(''),
            status: 0,
            signal: null,
          } as never
        }) as never,
      },
    })
    expect(seenArgs).toContain('-Passthrough')
    expect(seenSpecControlOnStdin).toBe(false)
    expect(seenSpecDenyPaths).toContain('C:\\Users\\alice\\.ray\\kernel')
    expect(seenEnv?.NODE_OPTIONS).toBeUndefined()
    expect(seenEnv?.OPENAI_API_KEY).toBeUndefined()
    expect(winSyncOk).toMatchObject({
      backend: 'windows-job',
      sandboxed: true,
      status: 'succeeded',
      exitCode: 0,
      stdout: 'win-sync-ok\n',
      stderr: '',
    })

    const winSyncFail = runIsolatedSubprocessSync({
      command: 'C:\\Windows\\System32\\cmd.exe',
      args: ['/c', 'exit 42'],
      cwd: 'C:\\Users\\alice\\ws',
      env: {},
      denyPaths: ['C:\\Users\\alice\\.ray\\kernel'],
      requireDenyPaths: true,
      timeoutMs: 5_000,
    }, {
      backend: 'windows-job',
      adapter: {
        platform: 'win32',
        verifyExecutable: () => true,
        spawnSync: ((_cmd: string, args: readonly string[]) => {
          expect(args).toContain('-Passthrough')
          return {
            pid: 1235,
            output: [null, Buffer.from('partial-out'), Buffer.from('child-boom\n')],
            stdout: Buffer.from('partial-out'),
            stderr: Buffer.from('child-boom\n'),
            status: 42,
            signal: null,
          } as never
        }) as never,
      },
    })
    expect(winSyncFail).toMatchObject({
      backend: 'windows-job',
      sandboxed: true,
      status: 'failed',
      exitCode: 42,
      stdout: 'partial-out',
      stderr: 'child-boom\n',
    })

    const winSyncTimeout = runIsolatedSubprocessSync({
      command: 'C:\\Windows\\System32\\cmd.exe',
      args: ['/c', 'timeout'],
      cwd: 'C:\\Users\\alice\\ws',
      env: {},
      denyPaths: ['C:\\Users\\alice\\.ray\\kernel'],
      requireDenyPaths: true,
      timeoutMs: 5_000,
    }, {
      backend: 'windows-job',
      adapter: {
        platform: 'win32',
        verifyExecutable: () => true,
        spawnSync: (() => ({
          pid: 1236,
          output: [null, Buffer.from(''), Buffer.from('')],
          stdout: Buffer.from(''),
          stderr: Buffer.from(''),
          status: null,
          signal: 'SIGTERM',
          error: Object.assign(new Error('ETIMEDOUT'), { code: 'ETIMEDOUT' }),
        }) as never) as never,
      },
    })
    expect(winSyncTimeout).toMatchObject({
      backend: 'windows-job',
      sandboxed: true,
      status: 'timed-out',
      reason: 'timeout',
    })

    if (!bwrapFunctional()) return
    const root = await makeTempDir('subproc-sync-')
    const ws = join(root, 'ws')
    const secretFile = join(root, 'secret.txt')
    await mkdir(ws, { mode: 0o700 })
    await writeFile(secretFile, 'SECRET_SYNC_CANARY', { mode: 0o600 })
    const syncRes = runIsolatedSubprocessSync({
      command: process.execPath,
      args: ['-e', `const fs=require('node:fs'); let s='OK'; try { s=fs.readFileSync(${JSON.stringify(secretFile)},'utf8'); } catch (e) { s='ERR:'+e.code; } console.log(JSON.stringify({ s, secretEnv: process.env.OPENAI_API_KEY ?? 'none', pub: process.env.PUBLIC_VAR ?? 'none' }));`],
      cwd: ws,
      env: { OPENAI_API_KEY: 'sk-sync-secret', PUBLIC_VAR: 'visible' },
      extraAllowedEnvKeys: ['PUBLIC_VAR', 'OPENAI_API_KEY'],
      denyPaths: [secretFile],
      requireDenyPaths: true,
      timeoutMs: 10_000,
    })
    expect(syncRes.sandboxed).toBe(true)
    expect(syncRes.status).toBe('succeeded')
    expect(JSON.parse(syncRes.stdout)).toEqual({
      s: 'ERR:EACCES',
      secretEnv: 'none',
      pub: 'visible',
    })
  })
})
