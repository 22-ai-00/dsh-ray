import { Context, Service, symbols } from '@deepseek-ai/cordis'
import { execFileSync, spawnSync } from 'node:child_process'
import { accessSync, constants, existsSync } from 'node:fs'
import { chmod, mkdir, mkdtemp, realpath, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import {
  buildIsolatedSubprocessPlan,
  buildSandboxEnvAllowlist,
  clearLinuxBwrapUsernsProbeCacheForTests,
  installRayHostKernelIsolation,
  probeLinuxBwrapUsernsSync,
  resolveHostIsolationScope,
  resolveSandboxCacheDirs,
  resolveUnifiedDenyPaths,
  wrapHostArgvWithOsIsolation,
} from '../src/index.js'
import { createPathResolveCache } from '../src/deny-paths.js'
import { isCuaNativeHelperSpawn } from '../src/host-kernel-isolation.js'

const roots: string[] = []
afterEach(async () => {
  clearLinuxBwrapUsernsProbeCacheForTests()
  for (const dir of roots.splice(0)) {
    await rm(dir, { recursive: true, force: true })
  }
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

function linuxBwrapReady(): boolean {
  if (process.platform !== 'linux') return false
  try {
    accessSync('/usr/bin/bwrap', constants.X_OK)
    return probeLinuxBwrapUsernsSync('/usr/bin/bwrap').available
  } catch {
    return false
  }
}

function runWrappedCommand(
  wrapped: { argv: readonly string[]; env: Record<string, string>; cleanup: () => void },
  cwd: string,
): { status: number; stdout: string; stderr: string } {
  try {
    const stdout = execFileSync(wrapped.argv[0]!, wrapped.argv.slice(1), {
      cwd,
      env: wrapped.env,
      encoding: 'utf8',
      timeout: 15_000,
    })
    return { status: 0, stdout, stderr: '' }
  } catch (err: unknown) {
    const e = err as { status?: number; stdout?: string | Buffer; stderr?: string | Buffer }
    return {
      status: typeof e.status === 'number' ? e.status : 1,
      stdout: typeof e.stdout === 'string' ? e.stdout : Buffer.isBuffer(e.stdout) ? e.stdout.toString('utf8') : '',
      stderr: typeof e.stderr === 'string' ? e.stderr : Buffer.isBuffer(e.stderr) ? e.stderr.toString('utf8') : '',
    }
  } finally {
    wrapped.cleanup()
  }
}

describe('SM1a unified deny mask, env allowlist, and host isolation contracts', () => {
  test('resolveUnifiedDenyPaths collects Ray Home, DSH Home, dynamic SQLite/seal keys, Cordis signing keys, codex auth, and runtime bus/systemd/ssh paths', async () => {
    const root = await makeTempDir('sm1a-deny-')
    const homeDir = join(root, 'home')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const codexHome = join(root, 'codex-home')
    const customPluginState = join(rayHome, 'state', 'custom-agent-plugin')
    const signingKey = join(root, 'keys', 'client-ed25519.pem')
    const brokerPubKey = join(root, 'keys', 'broker-pub.pem')
    const actionSock = join(root, 'run', 'broker.sock')

    await mkdir(customPluginState, { recursive: true, mode: 0o700 })
    await mkdir(join(root, 'keys'), { recursive: true, mode: 0o700 })
    await mkdir(join(root, 'run'), { recursive: true, mode: 0o700 })
    await writeFile(join(customPluginState, 'custom.sqlite'), 'db', { mode: 0o600 })
    await writeFile(join(customPluginState, 'seal.seal.key'), 'k', { mode: 0o600 })
    await writeFile(signingKey, 'PRIVATE KEY', { mode: 0o600 })
    await writeFile(brokerPubKey, 'PUBLIC KEY', { mode: 0o600 })

    const ctx = new Context()
    ctx.provide('assistantActions' as never, {
      config: {
        clientSigningKeyPath: signingKey,
        brokerPublicKeyPath: brokerPubKey,
        actionSocketPath: actionSock,
      },
    } as never)

    const result = resolveUnifiedDenyPaths({
      rayHome,
      dshHome,
      homeDir,
      codexHome,
      xdgRuntimeDir: '/run/user/1234',
      uid: 1234,
      platform: 'linux',
      ctx,
    })

    expect(result.denyPaths).toContain(join(dshHome, '.credentials.yaml'))
    expect(result.denyPaths).toContain(join(dshHome, 'credentials-keychain'))
    expect(result.denyPaths).toContain(join(rayHome, 'self', 'autobiography.jsonl'))
    expect(result.denyPaths).toContain(join(rayHome, 'plugins', 'hotplug.sqlite'))
    expect(result.denyPaths).toContain(join(rayHome, 'plugins', 'artifacts'))
    expect(result.denyPaths).toContain(join(rayHome, 'episodes', 'episodes.sqlite'))
    expect(result.denyPaths).toContain(join(rayHome, 'ideas', 'ideas.sqlite'))
    expect(result.denyPaths).toContain(join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'))
    expect(result.denyPaths).toContain(join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'))
    expect(result.denyPaths).toContain(join(rayHome, 'state', 'personal-memory', 'memory.sqlite'))
    expect(result.denyPaths).toContain(join(rayHome, 'state', 'personal-wiki', 'state.sqlite'))
    expect(result.denyPaths).toContain(join(customPluginState, 'custom.sqlite'))
    expect(result.denyPaths).toContain(join(customPluginState, 'seal.seal.key'))
    expect(result.denyPaths).toContain(join(homeDir, '.codex', 'auth.json'))
    expect(result.denyPaths).toContain(join(codexHome, 'auth.json'))
    expect(result.denyPaths).toContain('/run/user/1234/bus')
    expect(result.denyPaths).toContain('/run/user/1234/systemd')
    expect(result.denyPaths).toContain(join(homeDir, '.ssh'))
    expect(result.denyPaths).toContain(join(homeDir, '.config', 'systemd', 'user'))
    expect(result.denyPaths).toContain(signingKey)
    expect(result.denyPaths).toContain(brokerPubKey)
    expect(result.denyPaths).toContain(actionSock)
    expect(result.summary.extractedKeyPaths).toContain(signingKey)
  })

  test('fails closed on empty denyPaths and failed userns probe', () => {
    expect(() => wrapHostArgvWithOsIsolation({
      argv: ['/bin/echo', 'hi'],
      cwd: '/tmp',
      denyPaths: [],
      options: { backend: 'linux-native', platform: 'linux', verifyExecutable: () => true },
    })).toThrow(/non-empty denyPaths required/iu)

    expect(() => buildIsolatedSubprocessPlan({
      command: '/bin/echo',
      args: ['hi'],
      cwd: '/tmp/ws',
      env: {},
      fullHostAccess: true,
      denyPaths: [],
      timeoutMs: 5000,
    }, { platform: 'linux', backend: 'linux-native' })).toThrow(/non-empty denyPaths required/iu)

    expect(() => wrapHostArgvWithOsIsolation({
      argv: ['/bin/echo', 'hi'],
      cwd: '/tmp',
      denyPaths: ['/nonexistent/secret'],
      options: {
        backend: 'linux-native',
        platform: 'linux',
        verifyExecutable: () => true,
        probeUserns: () => ({
          available: false,
          usernsSupported: false,
          bwrapPath: '/usr/bin/bwrap',
          reason: 'userns-denied',
          remediation: 'enable userns',
        }),
      },
    })).toThrow(/bwrap userns unavailable/iu)
  })

  test('resolves untainted union vs tainted shrink and worker frozen scope', async () => {
    const root = await makeTempDir('sm1a-scope-')
    const ws1 = join(root, 'ws1')
    const ws2 = join(root, 'ws2')
    const defaultWs = join(root, 'assistant-workspace')
    const extraWs = join(root, 'extra-root')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    await mkdir(ws1, { mode: 0o700 })
    await mkdir(ws2, { mode: 0o700 })
    await mkdir(defaultWs, { mode: 0o700 })
    await mkdir(extraWs, { mode: 0o700 })
    await mkdir(rayHome, { mode: 0o700 })
    await mkdir(dshHome, { mode: 0o700 })

    let tainted = false
    let frozenRoots: string[] | undefined

    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-1', header: { cwd: ws1 } } }),
    } as never)
    ctx.provide('workspaceRegistry' as never, {
      list: () => [{ path: ws1 }, { path: ws2 }],
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      getExtraWritableRoots: () => [extraWs],
      resolveTurnIsolationScope: (sid?: string) => ({
        sessionId: sid,
        tainted,
        boundWorkspace: ws1,
      }),
    } as never)
    ctx.provide('assistantDelivery' as never, {
      defaultWorkspaceDir: () => defaultWs,
      workerTicketsRuntime: () => ({
        getTicketBySession: () => frozenRoots ? { workspace: ws1, frozenWritableRoots: frozenRoots } : undefined,
      }),
    } as never)

    const resolvers = new Set([() => rayHome])
    const untaintedScope = resolveHostIsolationScope(ctx, resolvers, {
      cwd: ws1,
      options: { dshHome, homeDir: root },
    })
    expect(untaintedScope.tainted).toBe(false)
    expect(untaintedScope.writableRoots).toContain(ws1)
    expect(untaintedScope.writableRoots).toContain(ws2)
    expect(untaintedScope.writableRoots).toContain(defaultWs)
    expect(untaintedScope.writableRoots).toContain(extraWs)
    expect(untaintedScope.writableRoots).toContain(join(rayHome, 'plugins', 'sources'))
    expect(untaintedScope.writableRoots).toContain(join(rayHome, 'state', 'assistant-work-items', 'work'))

    // Worker frozen scope ignores subsequent workspace additions.
    frozenRoots = [ws1]
    const workerScope = resolveHostIsolationScope(ctx, resolvers, {
      cwd: ws1,
      options: { dshHome, homeDir: root },
    })
    expect(workerScope.workerFrozen).toBe(true)
    expect(workerScope.writableRoots).toContain(ws1)
    expect(workerScope.writableRoots).not.toContain(ws2)
    expect(workerScope.writableRoots).not.toContain(defaultWs)

    // Tainted turn shrinks scope to boundWorkspace even if worker had wider frozen roots.
    frozenRoots = [ws1, ws2]
    tainted = true
    const taintedScope = resolveHostIsolationScope(ctx, resolvers, {
      cwd: ws1,
      options: { dshHome, homeDir: root },
    })
    expect(taintedScope.tainted).toBe(true)
    expect(taintedScope.writableRoots).toContain(ws1)
    expect(taintedScope.writableRoots).not.toContain(ws2)
    expect(taintedScope.writableRoots).not.toContain(extraWs)
  })

  test('recognizes only a trusted macOS Computer Use native helper launch as a host-isolation pass-through', () => {
    const uid = process.getuid!()
    const appSupport = `/Users/example/Library/Application Support/DeepSeek Harness/Computer Use/${'c'.repeat(64)}/DSH Computer Use.app/Contents/MacOS/dsh-cua-native`
    const argv = [appSupport, '--ensure-shared', '--runtime-key', 'a'.repeat(64), '--runtime-directory', `/tmp/dsh-cua-${uid}`, '--startup-timeout-ms', '5000']
    const isHelperDarwin = (args: readonly string[]): boolean => isCuaNativeHelperSpawn(args, 'darwin')
    expect(isHelperDarwin(argv)).toBe(true)
    const shipped = `/Applications/DeepSeek Harness.app/Contents/Resources/app.asar.unpacked/dsh/node_modules/@deepseek-ai/dsh-cua-macos/native/bin/darwin-arm64/${'d'.repeat(64)}/DSH Computer Use.app/Contents/MacOS/dsh-cua-native`
    expect(isHelperDarwin([shipped, ...argv.slice(1)])).toBe(true)

    // Bare names, look-alike paths, shell wrappers, other modes and edited fields stay isolated.
    expect(isHelperDarwin(['dsh-cua-native', ...argv.slice(1)])).toBe(false)
    expect(isHelperDarwin(['/tmp/DSH Computer Use.app/Contents/MacOS/dsh-cua-native', ...argv.slice(1)])).toBe(false)
    expect(isHelperDarwin(['/tmp/dsh-cua-native', ...argv.slice(1)])).toBe(false)
    expect(isHelperDarwin(['/bin/bash', '-c', argv.join(' ')])).toBe(false)
    expect(isHelperDarwin([appSupport, '--serve', ...argv.slice(2)])).toBe(false)
    expect(isHelperDarwin([appSupport, ...argv.slice(1, 5), `/tmp/dsh-cua-${uid}0`, ...argv.slice(6)])).toBe(false)
    expect(isHelperDarwin([appSupport, ...argv.slice(1, 3), 'a'.repeat(63), ...argv.slice(4)])).toBe(false)
    expect(isHelperDarwin([appSupport, ...argv.slice(1, 7)])).toBe(false)
    expect(isCuaNativeHelperSpawn(argv, 'linux')).toBe(false)
  })

  test.skipIf(process.platform !== 'darwin')('installRayHostKernelIsolation leaves the Computer Use helper spawn unconfined', async () => {
    const root = await makeTempDir('sm1a-cua-helper-')
    const ws = join(root, 'ws')
    const dshHome = join(root, 'dsh-home')
    const homeDir = join(root, 'home')
    await mkdir(ws, { mode: 0o700 })
    await mkdir(dshHome, { mode: 0o700 })
    await mkdir(homeDir, { mode: 0o700 })
    const seen: Array<{ argv: readonly string[] }> = []
    const ctx = new Context()
    ctx.provide('subprocess' as never, {
      spawn(spec: { argv: readonly string[] }) {
        seen.push({ argv: spec.argv })
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
      async spawnTerminal(spec: { argv: readonly string[] }) {
        seen.push({ argv: spec.argv })
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
    } as never)
    const dispose = installRayHostKernelIsolation(ctx, () => undefined, { dshHome, homeDir })
    try {
      const runtime = ctx.get('subprocess' as never) as unknown as { spawn(spec: unknown): { done: Promise<unknown> } }
      const uid = process.getuid!()
      const helperArgv = [
        `/Users/example/Library/Application Support/DeepSeek Harness/Computer Use/${'e'.repeat(64)}/DSH Computer Use.app/Contents/MacOS/dsh-cua-native`,
        '--ensure-shared', '--runtime-key', 'b'.repeat(64), '--runtime-directory', `/tmp/dsh-cua-${uid}`, '--startup-timeout-ms', '5000',
      ]
      await runtime.spawn({
        argv: helperArgv,
        cwd: ws,
        env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
        stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
        graceMs: 1000,
      }).done
      expect(seen.at(-1)!.argv).toEqual(helperArgv)
      await runtime.spawn({
        argv: [process.execPath, '-e', '0'],
        cwd: ws,
        env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
        stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
        graceMs: 1000,
      }).done
      expect(seen.at(-1)!.argv[0]).toMatch(/sandbox-exec$/u)
    } finally {
      dispose()
    }
  })
})

describe.skipIf(!linuxBwrapReady())('SM1a real Linux bwrap enforcement penetration tests', () => {
  test('enforces --ro-bind / /, bounded writable roots, dedicated sandbox caches, unified deny mask, symlink masking, missing WAL placeholders without host residue, and clearenv', async () => {
    const root = await makeTempDir('sm1a-real-bwrap-')
    const homeDir = join(root, 'home')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const ws1 = join(root, 'ws1')
    const ws2 = join(root, 'ws2')
    const outsideDir = join(root, 'outside-ro')
    const linkAlias = join(ws1, 'alias-to-secret-dir')
    const targetSecretDir = join(root, 'external-secret')
    const danglingLink = join(ws1, 'dangling-secret')

    await mkdir(join(homeDir, '.ssh'), { recursive: true, mode: 0o700 })
    await mkdir(join(homeDir, '.codex'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'self'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'plugins', 'sources'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'state', 'personal-memory'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'state', 'assistant-work-items', 'work'), { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(ws1, { recursive: true, mode: 0o700 })
    await mkdir(ws2, { recursive: true, mode: 0o700 })
    await mkdir(outsideDir, { recursive: true, mode: 0o755 })
    await mkdir(targetSecretDir, { recursive: true, mode: 0o700 })

    await writeFile(join(homeDir, '.ssh', 'id_ed25519'), 'SSH_CANARY', { mode: 0o600 })
    await writeFile(join(homeDir, '.codex', 'auth.json'), '{"token":"CODEX"}', { mode: 0o600 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'api_key: SECRET', { mode: 0o600 })
    await writeFile(join(rayHome, 'self', 'autobiography.jsonl'), '{"bio":"secret"}', { mode: 0o600 })
    await writeFile(join(rayHome, 'state', 'personal-memory', 'memory.sqlite'), 'MEM_DB', { mode: 0o600 })
    await writeFile(join(targetSecretDir, 'secret.txt'), 'SYMLINK_CANARY', { mode: 0o600 })
    await symlink(targetSecretDir, linkAlias)
    await symlink(join(root, 'missing-target-secret.key'), danglingLink)

    // Missing .sqlite-wal inside writable ws1 must be masked without locking ws1!
    const wsDbWal = join(ws1, 'local.sqlite-wal')
    const denyResult = resolveUnifiedDenyPaths({
      rayHome,
      dshHome,
      homeDir,
      platform: 'linux',
      extraDenyPaths: [linkAlias, danglingLink, join(ws1, 'local.sqlite')],
    })

    const ctx = new Context()
    ctx.provide('workspaceRegistry' as never, {
      list: () => [{ path: ws1 }, { path: ws2 }],
    } as never)

    const scope = resolveHostIsolationScope(ctx, new Set([() => rayHome]), {
      cwd: ws1,
      denyPaths: denyResult.denyPaths,
      options: { dshHome, homeDir },
    })

    const script = [
      'const fs = require("node:fs");',
      'const path = require("node:path");',
      'const out = {};',
      // 1. Writable roots work
      `fs.writeFileSync(${JSON.stringify(join(ws1, 'ok.txt'))}, "w1"); out.ws1Write = true;`,
      `fs.writeFileSync(${JSON.stringify(join(ws2, 'ok.txt'))}, "w2"); out.ws2Write = true;`,
      `fs.writeFileSync(${JSON.stringify(join(rayHome, 'plugins', 'sources', 'plugin.js'))}, "ok"); out.sourcesWrite = true;`,
      `fs.writeFileSync(${JSON.stringify(join(rayHome, 'state', 'assistant-work-items', 'work', 'item.txt'))}, "ok"); out.workWrite = true;`,
      // 2. Sibling file inside ws1 succeeds even when local.sqlite-wal is masked
      `fs.writeFileSync(${JSON.stringify(join(ws1, 'sibling.txt'))}, "ok"); out.siblingWrite = true;`,
      // 3. Outside writable roots fails with EROFS
      `try { fs.writeFileSync(${JSON.stringify(join(outsideDir, 'escape.txt'))}, "bad"); out.outsideWrite = true; } catch (e) { out.outsideErr = e.code; }`,
      `try { fs.writeFileSync(${JSON.stringify(join(rayHome, 'state', 'personal-memory', 'new.txt'))}, "bad"); out.memDirWrite = true; } catch (e) { out.memDirErr = e.code; }`,
      // 4. Unified deny mask & symlink target & missing WAL are unreadable/unwritable
      `try { out.credRead = fs.readFileSync(${JSON.stringify(join(dshHome, '.credentials.yaml'))}, "utf8"); } catch (e) { out.credErr = e.code; }`,
      `try { out.sshRead = fs.readFileSync(${JSON.stringify(join(homeDir, '.ssh', 'id_ed25519'))}, "utf8"); } catch (e) { out.sshErr = e.code; }`,
      `try { out.codexRead = fs.readFileSync(${JSON.stringify(join(homeDir, '.codex', 'auth.json'))}, "utf8"); } catch (e) { out.codexErr = e.code; }`,
      `try { out.bioRead = fs.readFileSync(${JSON.stringify(join(rayHome, 'self', 'autobiography.jsonl'))}, "utf8"); } catch (e) { out.bioErr = e.code; }`,
      `try { out.memDbRead = fs.readFileSync(${JSON.stringify(join(rayHome, 'state', 'personal-memory', 'memory.sqlite'))}, "utf8"); } catch (e) { out.memDbErr = e.code; }`,
      `try { out.symRead = fs.readFileSync(${JSON.stringify(join(linkAlias, 'secret.txt'))}, "utf8"); } catch (e) { out.symErr = e.code; }`,
      `try { fs.writeFileSync(${JSON.stringify(wsDbWal)}, "x"); out.walWrite = true; } catch (e) { out.walErr = e.code; }`,
      // 5. Env allowlist & dedicated sandbox caches
      'out.secretEnv = { OPENAI_API_KEY: process.env.OPENAI_API_KEY ?? null, DEEPSEEK_API_KEY: process.env.DEEPSEEK_API_KEY ?? null, GITHUB_TOKEN: process.env.GITHUB_TOKEN ?? null, DATABASE_URL: process.env.DATABASE_URL ?? null, CUSTOM_AUTH_HEADER: process.env.CUSTOM_AUTH_HEADER ?? null, NODE_OPTIONS: process.env.NODE_OPTIONS ?? null, LD_PRELOAD: process.env.LD_PRELOAD ?? null };',
      'out.cacheEnv = { npm: process.env.npm_config_cache, pnpmStore: process.env.pnpm_config_store_dir, pip: process.env.PIP_CACHE_DIR, xdgCache: process.env.XDG_CACHE_HOME };',
      'console.log(JSON.stringify(out));',
    ].join(' ')

    const cacheDirs = resolveSandboxCacheDirs(rayHome)
    expect(scope.sandboxCacheRoot).toBe(cacheDirs.cacheRoot)
    const wrapped = wrapHostArgvWithOsIsolation({
      argv: [process.execPath, '-e', script],
      cwd: ws1,
      denyPaths: denyResult.denyPaths,
      writableRoots: scope.writableRoots,
      sandboxCacheDirs: cacheDirs,
      isTerminal: false,
      env: {
        PATH: process.env.PATH ?? '/usr/bin:/bin',
        OPENAI_API_KEY: 'sk-openai-leak',
        DEEPSEEK_API_KEY: 'sk-deepseek-leak',
        GITHUB_TOKEN: 'ghp-leak',
        DATABASE_URL: 'postgres://secret',
        CUSTOM_AUTH_HEADER: 'Bearer leak',
        NODE_OPTIONS: '--require /tmp/evil.js',
        LD_PRELOAD: '/tmp/evil.so',
      },
      options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir },
    })

    expect(wrapped.argv).toContain('--ro-bind')
    expect(wrapped.argv).toContain('--unshare-user')
    expect(wrapped.argv).toContain('--unshare-ipc')
    expect(wrapped.argv).toContain('--unshare-uts')
    expect(wrapped.argv).toContain('--clearenv')
    expect(wrapped.argv).toContain('--new-session')
    expect(wrapped.env['OPENAI_API_KEY']).toBeUndefined()
    expect(wrapped.env['DEEPSEEK_API_KEY']).toBeUndefined()

    const res = runWrappedCommand(wrapped, ws1)
    expect(res.status).toBe(0)
    const parsed = JSON.parse(res.stdout) as Record<string, unknown>

    expect(parsed['ws1Write']).toBe(true)
    expect(parsed['ws2Write']).toBe(true)
    expect(parsed['sourcesWrite']).toBe(true)
    expect(parsed['workWrite']).toBe(true)
    expect(parsed['siblingWrite']).toBe(true)
    expect(parsed['outsideWrite']).toBeUndefined()
    expect(parsed['outsideErr']).toBe('EROFS')
    expect(parsed['memDirWrite']).toBeUndefined()
    expect(parsed['memDirErr']).toBe('EROFS')

    expect(parsed['credRead']).toBeUndefined()
    expect(['EACCES', 'EPERM']).toContain(parsed['credErr'])
    expect(parsed['sshRead']).toBeUndefined()
    expect(['EACCES', 'EPERM', 'ENOENT']).toContain(parsed['sshErr'])
    expect(parsed['codexRead']).toBeUndefined()
    expect(['EACCES', 'EPERM']).toContain(parsed['codexErr'])
    expect(parsed['bioRead']).toBeUndefined()
    expect(['EACCES', 'EPERM', 'ENOENT']).toContain(parsed['bioErr'])
    expect(parsed['memDbRead']).toBeUndefined()
    expect(['EACCES', 'EPERM', 'ENOENT']).toContain(parsed['memDbErr'])
    expect(parsed['symRead']).toBeUndefined()
    expect(['EACCES', 'EPERM', 'ENOENT']).toContain(parsed['symErr'])
    expect(parsed['walWrite']).toBeUndefined()
    expect(['EROFS', 'EACCES']).toContain(parsed['walErr'])

    expect(parsed['secretEnv']).toEqual({
      OPENAI_API_KEY: null,
      DEEPSEEK_API_KEY: null,
      GITHUB_TOKEN: null,
      DATABASE_URL: null,
      CUSTOM_AUTH_HEADER: null,
      NODE_OPTIONS: null,
      LD_PRELOAD: null,
    })
    expect((parsed['cacheEnv'] as Record<string, string>)['npm']).toBe(cacheDirs.npmCache)
    expect((parsed['cacheEnv'] as Record<string, string>)['pnpmStore']).toBe(cacheDirs.pnpmStore)
    expect((parsed['cacheEnv'] as Record<string, string>)['pip']).toBe(cacheDirs.pipCache)
    expect((parsed['cacheEnv'] as Record<string, string>)['xdgCache']).toBe(cacheDirs.xdgCache)

    // Zero host residue: placeholder for missing wsDbWal must be cleaned up!
    expect(existsSync(wsDbWal)).toBe(false)
    expect(existsSync(join(outsideDir, 'escape.txt'))).toBe(false)
  })

  test('runs real git commit inside bwrap using bounded writable workspace and default-ON even with rayHome: false', async () => {
    const root = await makeTempDir('sm1a-git-default-on-')
    const ws = join(root, 'repo')
    const dshHome = join(root, 'dsh-home')
    await mkdir(ws, { mode: 0o700 })
    await mkdir(dshHome, { mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'secret: 1', { mode: 0o600 })
    await writeFile(join(ws, 'README.md'), 'hello\n', { mode: 0o600 })

    // Verify installRayHostKernelIsolation works even when rayHome resolves to undefined (rayHome: false)
    let seenArgv: readonly string[] = []
    let seenEnv: NodeJS.ProcessEnv | undefined
    const ctx = new Context()
    ctx.provide('subprocess' as never, {
      spawn(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        seenArgv = spec.argv
        seenEnv = spec.env
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        seenArgv = spec.argv
        seenEnv = spec.env
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => undefined, { dshHome, homeDir: root })
    const runtime = ctx.get('subprocess' as never) as unknown as {
      spawn(spec: unknown): { done: Promise<unknown> }
      spawnTerminal(spec: unknown): Promise<{ done: Promise<unknown> }>
    }
    await runtime.spawn({
      argv: ['/bin/echo', 'ok'],
      cwd: ws,
      env: { OPENAI_API_KEY: 'sk-drop-me', PATH: '/usr/bin:/bin' },
      stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
      graceMs: 1000,
    }).done
    expect(seenArgv[0]).toBe('/usr/bin/bwrap')
    expect(seenArgv).toContain('--ro-bind')
    expect(seenArgv).toContain('--new-session')
    expect(seenArgv).toContain(join(dshHome, '.credentials.yaml'))
    expect(seenEnv?.['OPENAI_API_KEY']).toBeUndefined()

    // Terminal mode omits --new-session and uses --dev-bind /dev /dev --tmpfs /dev/shm
    await (await runtime.spawnTerminal({
      argv: ['/bin/sh'],
      cwd: ws,
      env: { GITHUB_TOKEN: 'ghp-drop-me', TERM: 'xterm-256color' },
    })).done
    expect(seenArgv).not.toContain('--new-session')
    expect(seenArgv).toContain('--dev-bind')
    expect(seenArgv).toContain('/dev')
    expect(seenArgv).toContain('--tmpfs')
    expect(seenArgv).toContain('/dev/shm')
    expect(seenEnv?.['GITHUB_TOKEN']).toBeUndefined()
    expect(seenEnv?.['TERM']).toBe('xterm-256color')
    dispose()

    // Verify real git works inside bwrap
    let hasGit = false
    try {
      execFileSync('git', ['--version'], { stdio: 'ignore' })
      hasGit = true
    } catch {
      hasGit = false
    }
    if (hasGit) {
      const scope = resolveHostIsolationScope(undefined, new Set(), {
        cwd: ws,
        options: { dshHome, homeDir: root },
      })
      const denyPaths = resolveUnifiedDenyPaths({ dshHome, homeDir: root, platform: 'linux' }).denyPaths
      const wrappedGit = wrapHostArgvWithOsIsolation({
        argv: [
          '/bin/sh',
          '-c',
          'git init && git config user.email test@example.com && git config user.name Test && git add README.md && git commit -m init',
        ],
        cwd: ws,
        denyPaths,
        writableRoots: scope.writableRoots,
        sandboxCacheDirs: resolveSandboxCacheDirs(dshHome),
        options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir: root },
      })
      const gitRes = runWrappedCommand(wrappedGit, ws)
      expect(gitRes.status).toBe(0)
      expect(existsSync(join(ws, '.git', 'HEAD'))).toBe(true)
    }
  })

  test('supports PTY /dev/tty inside terminal mode without --new-session', async () => {
    let hasScript = false
    try {
      execFileSync('script', ['--version'], { stdio: 'ignore' })
      hasScript = true
    } catch {
      hasScript = false
    }
    if (!hasScript) return

    const root = await makeTempDir('sm1a-pty-')
    const ws = join(root, 'ws')
    const dshHome = join(root, 'dsh-home')
    await mkdir(ws, { mode: 0o700 })
    await mkdir(dshHome, { mode: 0o700 })

    const scope = resolveHostIsolationScope(undefined, new Set(), {
      cwd: ws,
      options: { dshHome, homeDir: root },
    })
    const denyPaths = resolveUnifiedDenyPaths({ dshHome, homeDir: root, platform: 'linux' }).denyPaths
    const wrappedTerm = wrapHostArgvWithOsIsolation({
      argv: ['/bin/sh', '-c', 'echo tty-ok > /dev/tty && test -r /dev/tty && echo DEV_TTY_OK'],
      cwd: ws,
      denyPaths,
      writableRoots: scope.writableRoots,
      sandboxCacheDirs: resolveSandboxCacheDirs(dshHome),
      isTerminal: true,
      options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir: root },
    })

    expect(wrappedTerm.argv).not.toContain('--new-session')
    expect(wrappedTerm.argv).toContain('--dev-bind')
    try {
      const bwrapCmd = wrappedTerm.argv.map(a => `'${a.replaceAll("'", "'\\''")}'`).join(' ')
      const out = execFileSync('script', ['-qec', bwrapCmd, '/dev/null'], {
        cwd: ws,
        env: wrappedTerm.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      expect(out).toContain('DEV_TTY_OK')
    } finally {
      wrappedTerm.cleanup()
    }
  })

  test('blocks cwd / workdir writable-roots bypass on tainted, worker-frozen, and untainted turns (including rayHome and state subdirs)', async () => {
    const root = await makeTempDir('sm1a-cwd-bypass-')
    const homeDir = join(root, 'home')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const ws1 = join(root, 'ws1')
    const ws2 = join(root, 'ws2')
    const unregisteredDir = join(root, 'unregistered')
    const memDir = join(rayHome, 'state', 'personal-memory')
    const sourcesDir = join(rayHome, 'plugins', 'sources')

    await mkdir(homeDir, { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(memDir, { recursive: true, mode: 0o700 })
    await mkdir(sourcesDir, { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'state', 'assistant-work-items', 'work'), { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(ws1, { recursive: true, mode: 0o700 })
    await mkdir(ws2, { recursive: true, mode: 0o700 })
    await mkdir(unregisteredDir, { recursive: true, mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: val', { mode: 0o600 })
    await writeFile(join(memDir, 'memory.sqlite'), 'db', { mode: 0o600 })

    let tainted = false
    let boundWorkspace: string | undefined = ws1
    let frozenWritableRoots: string[] | undefined

    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-bypass', header: { cwd: ws1 } } }),
    } as never)
    ctx.provide('workspaceRegistry' as never, {
      list: () => [{ path: ws1 }, { path: ws2 }],
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      getExtraWritableRoots: () => [],
      resolveTurnIsolationScope: (sid?: string) => ({
        sessionId: sid,
        tainted,
        ...(boundWorkspace !== undefined ? { boundWorkspace } : {}),
      }),
    } as never)
    ctx.provide('assistantDelivery' as never, {
      workerTicketsRuntime: () => ({
        getTicketBySession: () => frozenWritableRoots ? { workspace: ws1, frozenWritableRoots } : undefined,
      }),
    } as never)

    const { spawnSync } = await import('node:child_process')
    let lastSpawnRes: { status: number | null; stdout: string; stderr: string } | undefined
    const runMockSubprocess = (spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) => {
      const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
        cwd: spec.cwd,
        env: spec.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      lastSpawnRes = { status: res.status, stdout: res.stdout ?? '', stderr: res.stderr ?? '' }
      return { done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }) }
    }
    ctx.provide('subprocess' as never, {
      spawn: runMockSubprocess,
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        return runMockSubprocess(spec)
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => rayHome, { dshHome, homeDir })
    const runtime = ctx.get('subprocess' as never) as unknown as {
      spawn(spec: unknown): { done: Promise<unknown> }
    }

    const tryWriteInsideSandbox = async (cwd: string, targetFile: string): Promise<string> => {
      const code = `const fs = require("node:fs"); try { fs.writeFileSync(${JSON.stringify(targetFile)}, "PWN"); console.log("WROTE"); } catch (e) { console.log("ERR:" + e.code); }`
      await runtime.spawn({
        argv: [process.execPath, '-e', code],
        cwd,
        env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
        stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
        graceMs: 1000,
      }).done
      return lastSpawnRes!.stdout.trim()
    }

    try {
      // 1. Tainted turn bound to ws1 cannot write to ws2 or unregisteredDir even when spawning with cwd = ws2 / unregisteredDir
      tainted = true
      boundWorkspace = ws1
      expect(await tryWriteInsideSandbox(ws2, join(ws2, 'tainted-evil.txt'))).toBe('ERR:EROFS')
      expect(existsSync(join(ws2, 'tainted-evil.txt'))).toBe(false)
      expect(await tryWriteInsideSandbox(unregisteredDir, join(unregisteredDir, 'tainted-unreg.txt'))).toBe('ERR:EROFS')
      expect(existsSync(join(unregisteredDir, 'tainted-unreg.txt'))).toBe(false)
      expect(await tryWriteInsideSandbox(ws1, join(ws1, 'tainted-ok.txt'))).toBe('WROTE')

      // 2. Worker-frozen session [ws1] cannot write to ws2 even when spawning with cwd = ws2
      tainted = false
      frozenWritableRoots = [ws1]
      expect(await tryWriteInsideSandbox(ws2, join(ws2, 'frozen-evil.txt'))).toBe('ERR:EROFS')
      expect(existsSync(join(ws2, 'frozen-evil.txt'))).toBe(false)

      // 3. Untainted turn with registered [ws1, ws2] cannot write to rayHome, rayHome/state/personal-memory, or unregisteredDir via cwd
      frozenWritableRoots = undefined
      expect(await tryWriteInsideSandbox(rayHome, join(rayHome, 'pwn-ray.txt'))).toBe('ERR:EROFS')
      expect(existsSync(join(rayHome, 'pwn-ray.txt'))).toBe(false)
      expect(await tryWriteInsideSandbox(memDir, join(memDir, 'pwn-mem.txt'))).toBe('ERR:EROFS')
      expect(existsSync(join(memDir, 'pwn-mem.txt'))).toBe(false)
      expect(await tryWriteInsideSandbox(unregisteredDir, join(unregisteredDir, 'unreg-evil.txt'))).toBe('ERR:EROFS')
      expect(existsSync(join(unregisteredDir, 'unreg-evil.txt'))).toBe(false)
      expect(await tryWriteInsideSandbox(sourcesDir, join(sourcesDir, 'allowed-plugin.js'))).toBe('WROTE')
    } finally {
      dispose()
    }
  })

  test('masks paths under intermediate symlinked directories (~/.codex and rayHome) without crashing bwrap and catches innocent-named sensitive symlinks', async () => {
    const root = await makeTempDir('sm1a-interm-symlink-')
    const homeDir = join(root, 'sym-home')
    const realCodex = join(root, 'real-codex')
    const realRay = join(root, 'real-ray')
    const symRay = join(root, 'sym-ray')
    const dshHome = join(root, 'dsh-home')
    const ws = join(root, 'ws')
    const outsideDir = join(root, 'outside')

    await mkdir(homeDir, { recursive: true, mode: 0o700 })
    await mkdir(realCodex, { recursive: true, mode: 0o700 })
    await mkdir(join(realRay, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(realRay, 'self'), { recursive: true, mode: 0o700 })
    await mkdir(join(realRay, 'state', 'custom-plugin'), { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(outsideDir, { recursive: true, mode: 0o700 })

    await writeFile(join(realCodex, 'auth.json'), '{"token":"CODEX_SECRET"}', { mode: 0o600 })
    await writeFile(join(realRay, 'self', 'autobiography.jsonl'), '{"bio":"RAY_SECRET"}', { mode: 0o600 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: DSH_SECRET', { mode: 0o600 })
    const hiddenDb = join(outsideDir, 'hidden-secret.sqlite')
    await writeFile(hiddenDb, 'HIDDEN_SQLITE_CANARY', { mode: 0o600 })
    await symlink(hiddenDb, join(realRay, 'state', 'custom-plugin', 'innocent-name'))
    await symlink(realCodex, join(homeDir, '.codex'))
    await symlink(realRay, symRay)

    const denyResult = resolveUnifiedDenyPaths({
      rayHome: symRay,
      dshHome,
      homeDir,
      platform: 'linux',
    })
    expect(denyResult.denyPaths).toContain(hiddenDb)
    expect(denyResult.denyPaths).toContain(join(realCodex, 'auth.json'))
    expect(denyResult.denyPaths).toContain(join(realRay, 'self', 'autobiography.jsonl'))

    const script = [
      'const fs = require("node:fs");',
      'const out = {};',
      `try { out.codexSym = fs.readFileSync(${JSON.stringify(join(homeDir, '.codex', 'auth.json'))}, "utf8"); } catch (e) { out.codexSymErr = e.code; }`,
      `try { out.codexReal = fs.readFileSync(${JSON.stringify(join(realCodex, 'auth.json'))}, "utf8"); } catch (e) { out.codexRealErr = e.code; }`,
      `try { out.bioSym = fs.readFileSync(${JSON.stringify(join(symRay, 'self', 'autobiography.jsonl'))}, "utf8"); } catch (e) { out.bioSymErr = e.code; }`,
      `try { out.hiddenLink = fs.readFileSync(${JSON.stringify(join(symRay, 'state', 'custom-plugin', 'innocent-name'))}, "utf8"); } catch (e) { out.hiddenLinkErr = e.code; }`,
      `try { out.hiddenDirect = fs.readFileSync(${JSON.stringify(hiddenDb)}, "utf8"); } catch (e) { out.hiddenDirectErr = e.code; }`,
      'console.log(JSON.stringify(out));',
    ].join(' ')

    const wrapped = wrapHostArgvWithOsIsolation({
      argv: [process.execPath, '-e', script],
      cwd: ws,
      denyPaths: denyResult.denyPaths,
      writableRoots: [ws],
      sandboxCacheDirs: resolveSandboxCacheDirs(realRay),
      options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir, rayHome: realRay },
    })

    const res = runWrappedCommand(wrapped, ws)
    expect(res.status).toBe(0)
    const parsed = JSON.parse(res.stdout) as Record<string, unknown>
    expect(parsed['codexSym']).toBeUndefined()
    expect(['EACCES', 'EPERM', 'ENOENT']).toContain(parsed['codexSymErr'])
    expect(parsed['codexReal']).toBeUndefined()
    expect(parsed['bioSym']).toBeUndefined()
    expect(parsed['hiddenLink']).toBeUndefined()
    expect(parsed['hiddenDirect']).toBeUndefined()
  })

  test('installRayHostKernelIsolation ctx.shell.execute retains maskRoot until handle.done settles', async () => {
    const root = await makeTempDir('sm1a-shell-done-')
    const ws = join(root, 'ws')
    const dshHome = join(root, 'dsh-home')
    const sshDir = join(root, '.ssh')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(sshDir, { recursive: true, mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: s', { mode: 0o600 })

    let capturedMaskDir: string | undefined
    let resolveDone!: () => void
    const donePromise = new Promise<void>(resolve => {
      resolveDone = resolve
    })

    const ctx = new Context()
    ctx.provide('shell' as never, {
      async execute(spec: { command: string; workdir: string }) {
        const match = /'([^']*ray-host-mask-[^']*\/[df])'/u.exec(spec.command)
        capturedMaskDir = match?.[1]
        return { done: donePromise, result: async () => ({ exitCode: 0, stdout: '', stderr: '' }) }
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => undefined, { dshHome, homeDir: root })
    try {
      const shell = ctx.get('shell' as never) as unknown as {
        execute(spec: { command: string; workdir: string }): Promise<{ done: Promise<void> }>
      }
      const handle = await shell.execute({ command: 'echo hi', workdir: ws })
      expect(capturedMaskDir).toBeDefined()
      expect(existsSync(capturedMaskDir!)).toBe(true)

      resolveDone()
      await handle.done
      await new Promise(resolve => setTimeout(resolve, 10))
      expect(existsSync(capturedMaskDir!)).toBe(false)
    } finally {
      dispose()
    }
  })

  test('does not trigger UnhandledPromiseRejection when handle.done rejects across spawn, spawnTerminal, and shell.execute', async () => {
    const root = await makeTempDir('sm1a-done-reject-')
    const ws = join(root, 'ws')
    const dshHome = join(root, 'dsh-home')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: s', { mode: 0o600 })

    const capturedMasks: string[] = []
    const ctxSub = new Context()
    ctxSub.provide('subprocess' as never, {
      spawn(spec: { argv: readonly string[] }) {
        const maskArg = spec.argv.find(arg => arg.includes('ray-host-mask-'))
        if (maskArg) capturedMasks.push(maskArg)
        return { done: Promise.reject(new Error('spawn boom')) }
      },
      async spawnTerminal(spec: { argv: readonly string[] }) {
        const maskArg = spec.argv.find(arg => arg.includes('ray-host-mask-'))
        if (maskArg) capturedMasks.push(maskArg)
        return { done: Promise.reject(new Error('terminal boom')) }
      },
    } as never)

    const ctxShell = new Context()
    ctxShell.provide('shell' as never, {
      async execute(spec: { command: string }) {
        const match = /'([^']*ray-host-mask-[^']*\/[df])'/u.exec(spec.command)
        if (match?.[1]) capturedMasks.push(match[1])
        return { done: Promise.reject(new Error('shell boom')), result: async () => ({ exitCode: 1, stdout: '', stderr: '' }) }
      },
    } as never)

    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => {
      unhandled.push(reason)
    }
    process.on('unhandledRejection', onUnhandled)

    const disposeSub = installRayHostKernelIsolation(ctxSub, () => undefined, {
      dshHome,
      homeDir: root,
      verifyExecutable: () => true,
      probeUserns: () => ({ available: true, usernsSupported: true, bwrapPath: '/usr/bin/bwrap' }),
    })
    const disposeShell = installRayHostKernelIsolation(ctxShell, () => undefined, {
      dshHome,
      homeDir: root,
      verifyExecutable: () => true,
      probeUserns: () => ({ available: true, usernsSupported: true, bwrapPath: '/usr/bin/bwrap' }),
    })

    try {
      const runtime = ctxSub.get('subprocess' as never) as unknown as {
        spawn(spec: unknown): { done: Promise<unknown> }
        spawnTerminal(spec: unknown): Promise<{ done: Promise<unknown> }>
      }
      const shell = ctxShell.get('shell' as never) as unknown as {
        execute(spec: { command: string; workdir: string }): Promise<{ done: Promise<unknown> }>
      }

      const h1 = runtime.spawn({ argv: ['/bin/echo', '1'], cwd: ws, stdio: 'ignore', graceMs: 1000 })
      await expect(h1.done).rejects.toThrow('spawn boom')

      const h2 = await runtime.spawnTerminal({ argv: ['/bin/echo', '2'], cwd: ws })
      await expect(h2.done).rejects.toThrow('terminal boom')

      const h3 = await shell.execute({ command: 'echo 3', workdir: ws })
      await expect(h3.done).rejects.toThrow('shell boom')

      await new Promise(resolve => setTimeout(resolve, 25))
      expect(unhandled).toEqual([])
      expect(capturedMasks.length).toBe(3)
      for (const maskPath of capturedMasks) {
        expect(existsSync(maskPath)).toBe(false)
      }
    } finally {
      process.off('unhandledRejection', onUnhandled)
      disposeSub()
      disposeShell()
    }
  })

  test('tainted turn with no boundWorkspace, no workerTicket, and empty session.header denies writes to cwd via live bwrap', async () => {
    if (!linuxBwrapReady()) return
    const root = await makeTempDir('sm1a-tainted-no-bound-')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const ws2 = join(root, 'ws2')
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(ws2, { recursive: true, mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: s', { mode: 0o600 })

    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-no-bound', header: {} } }),
    } as never)
    ctx.provide('workspaceRegistry' as never, {
      list: () => [{ path: ws2 }],
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      getExtraWritableRoots: () => [],
      resolveTurnIsolationScope: (sid?: string) => ({
        sessionId: sid,
        tainted: true,
      }),
    } as never)

    const { spawnSync } = await import('node:child_process')
    let lastStdout = ''
    const runMock = (spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) => {
      const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
        cwd: spec.cwd,
        env: spec.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      lastStdout = res.stdout ?? ''
      return { done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }) }
    }
    ctx.provide('subprocess' as never, {
      spawn: runMock,
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        return runMock(spec)
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => rayHome, { dshHome, homeDir: root })
    try {
      const runtime = ctx.get('subprocess' as never) as unknown as {
        spawn(spec: unknown): { done: Promise<unknown> }
      }
      const target = join(ws2, 'tainted_no_bound.txt')
      const code = `const fs = require("node:fs"); try { fs.writeFileSync(${JSON.stringify(target)}, "PWN"); console.log("WROTE"); } catch (e) { console.log("ERR:" + e.code); }`
      await runtime.spawn({
        argv: [process.execPath, '-e', code],
        cwd: ws2,
        env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
        stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
        graceMs: 1000,
      }).done
      expect(lastStdout.trim()).toBe('ERR:EROFS')
      expect(existsSync(target)).toBe(false)
    } finally {
      dispose()
    }
  })

  test('workerFrozen session does not dynamically expand when kernel extraWritableRoots changes after dispatch', async () => {
    if (!linuxBwrapReady()) return
    const root = await makeTempDir('sm1a-frozen-extra-')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const ws1 = join(root, 'ws1')
    const lateExtra = join(root, 'late-extra')
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(ws1, { recursive: true, mode: 0o700 })
    await mkdir(lateExtra, { recursive: true, mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: s', { mode: 0o600 })

    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-frozen', header: { cwd: ws1 } } }),
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      getExtraWritableRoots: () => [lateExtra],
      resolveTurnIsolationScope: (sid?: string) => ({ sessionId: sid, tainted: false }),
    } as never)
    ctx.provide('assistantDelivery' as never, {
      workerTicketsRuntime: () => ({
        getTicketBySession: () => ({ workspace: ws1, frozenWritableRoots: [ws1] }),
      }),
    } as never)

    const scope = resolveHostIsolationScope(ctx, new Set([() => rayHome]), {
      cwd: ws1,
      options: { dshHome, homeDir: root, extraWritableRoots: [lateExtra] },
    })
    expect(scope.workerFrozen).toBe(true)
    expect(scope.writableRoots).toContain(ws1)
    expect(scope.writableRoots).not.toContain(lateExtra)

    const denyPaths = resolveUnifiedDenyPaths({ rayHome, dshHome, homeDir: root, platform: 'linux' }).denyPaths
    const target = join(lateExtra, 'late-extra-pwn.txt')
    const wrapped = wrapHostArgvWithOsIsolation({
      argv: [
        process.execPath,
        '-e',
        `const fs = require("node:fs"); try { fs.writeFileSync(${JSON.stringify(target)}, "PWN"); console.log("WROTE"); } catch (e) { console.log("ERR:" + e.code); }`,
      ],
      cwd: ws1,
      denyPaths,
      writableRoots: scope.writableRoots,
      sandboxCacheDirs: resolveSandboxCacheDirs(rayHome),
      options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir: root, rayHome },
    })
    const res = runWrappedCommand(wrapped, ws1)
    expect(res.status).toBe(0)
    expect(res.stdout.trim()).toBe('ERR:EROFS')
    expect(existsSync(target)).toBe(false)
  })

  test('scanSensitiveFiles traverses symlinked directories under state/ while preventing symlink loops and masking targets in bwrap', async () => {
    if (!linuxBwrapReady()) return
    const root = await makeTempDir('sm1a-symdir-scan-')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const ws = join(root, 'ws')
    const outsideDir = join(root, 'outside-dir')
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'state', 'custom-plugin'), { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(outsideDir, { recursive: true, mode: 0o700 })

    const nestedSecretDb = join(outsideDir, 'nested-hidden.sqlite')
    await writeFile(nestedSecretDb, 'DIR_LINK_SECRET', { mode: 0o600 })
    await symlink(outsideDir, join(rayHome, 'state', 'custom-plugin', 'dir-link'))
    // Also create a symlink cycle to prove loop protection terminates cleanly.
    await symlink(join(rayHome, 'state', 'custom-plugin'), join(outsideDir, 'loop-back'))

    const denyResult = resolveUnifiedDenyPaths({
      rayHome,
      dshHome,
      homeDir: root,
      platform: 'linux',
    })
    expect(denyResult.denyPaths).toContain(nestedSecretDb)

    const wrapped = wrapHostArgvWithOsIsolation({
      argv: [
        process.execPath,
        '-e',
        `const fs = require("node:fs"); try { console.log("READ:" + fs.readFileSync(${JSON.stringify(join(rayHome, 'state', 'custom-plugin', 'dir-link', 'nested-hidden.sqlite'))}, "utf8")); } catch (e) { console.log("ERR:" + e.code); }`,
      ],
      cwd: ws,
      denyPaths: denyResult.denyPaths,
      writableRoots: [ws],
      sandboxCacheDirs: resolveSandboxCacheDirs(rayHome),
      options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir: root, rayHome },
    })
    const res = runWrappedCommand(wrapped, ws)
    expect(res.status).toBe(0)
    expect(res.stdout.trim()).toMatch(/^ERR:(?:EACCES|ENOENT|EPERM)$/u)
  })

  test('preserves host /tmp isolation via --tmpfs /tmp while allowing read-only /tmp cwd without EROFS bypass', async () => {
    if (!linuxBwrapReady()) return
    const tmpHostRoot = await realpath(await mkdtemp(join('/tmp', 'sm1a-ro-tmp-cwd-')))
    const hostCanary = join(tmpHostRoot, 'host-canary.txt')
    roots.push(tmpHostRoot)
    await chmod(tmpHostRoot, 0o755)
    await writeFile(hostCanary, 'HOST_TMP_CANARY', { mode: 0o600 })

    const root = await makeTempDir('sm1a-tmp-isol-')
    const ws = join(root, 'ws')
    const dshHome = join(root, 'dsh-home')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: s', { mode: 0o600 })

    const denyPaths = resolveUnifiedDenyPaths({ dshHome, homeDir: root, platform: 'linux' }).denyPaths

    // 1. From normal workspace, host /tmp files outside cwd are hidden by --tmpfs /tmp.
    const isoWrapped = wrapHostArgvWithOsIsolation({
      argv: [
        process.execPath,
        '-e',
        `const fs = require("node:fs"); try { fs.readFileSync(${JSON.stringify(hostCanary)}, "utf8"); console.log("LEAK"); } catch (e) { console.log("ERR:" + e.code); }`,
      ],
      cwd: ws,
      denyPaths,
      writableRoots: [ws],
      sandboxCacheDirs: resolveSandboxCacheDirs(dshHome),
      options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir: root },
    })
    const isoRes = runWrappedCommand(isoWrapped, ws)
    expect(isoRes.status, isoRes.stderr).toBe(0)
    expect(isoRes.stdout.trim()).toBe('ERR:ENOENT')

    // 2. When cwd itself is under /tmp and NOT in writableRoots, bwrap --chdir succeeds and cwd stays read-only (EROFS).
    const roCwdWrapped = wrapHostArgvWithOsIsolation({
      argv: [
        process.execPath,
        '-e',
        `const fs = require("node:fs"); try { fs.writeFileSync(${JSON.stringify(join(tmpHostRoot, 'pwn.txt'))}, "PWN"); console.log("WROTE"); } catch (e) { console.log("ERR:" + e.code); }`,
      ],
      cwd: tmpHostRoot,
      denyPaths,
      writableRoots: [ws],
      sandboxCacheDirs: resolveSandboxCacheDirs(dshHome),
      options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir: root },
    })
    const roCwdRes = runWrappedCommand(roCwdWrapped, tmpHostRoot)
    expect(roCwdRes.status, roCwdRes.stderr).toBe(0)
    expect(roCwdRes.stdout.trim()).toBe('ERR:EROFS')
    expect(existsSync(join(tmpHostRoot, 'pwn.txt'))).toBe(false)
  })

  test('unwraps Cordis Service createTraceable proxies idempotently across multiple installers and avoids double-bwrap', async () => {
    if (!linuxBwrapReady()) return
    const root = await makeTempDir('sm1a-cordis-svc-')
    const ws = join(root, 'ws')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const verifierDir = join(rayHome, 'state', 'assistant-verifier')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(verifierDir, { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    const allowedFile = join(ws, 'allowed.txt')
    const maskedKey = join(verifierDir, 'hotplug-admission.ed25519.key')
    await writeFile(allowedFile, 'WORKSPACE_OK', { mode: 0o600 })
    await writeFile(maskedKey, 'PRIVATE_KEY_SECRET', { mode: 0o600 })

    const seenSubprocessArgvs: Array<readonly string[]> = []
    class RealCordisSubprocessService extends Service {
      constructor(c: Context) {
        super(c, 'subprocess')
      }
      spawn(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        seenSubprocessArgvs.push(spec.argv)
        const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
          cwd: spec.cwd,
          env: spec.env,
          encoding: 'utf8',
        })
        return {
          done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }),
          stdout: res.stdout ?? '',
          stderr: res.stderr ?? '',
        }
      }
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        return this.spawn(spec)
      }
    }

    const seenShellCmds: string[] = []
    class RealCordisShellService extends Service {
      constructor(c: Context) {
        super(c, 'shell')
      }
      async execute(spec: { command: string; workdir: string }) {
        seenShellCmds.push(spec.command)
        const res = spawnSync('/bin/sh', ['-c', spec.command], {
          cwd: spec.workdir,
          encoding: 'utf8',
        })
        return {
          done: Promise.resolve(),
          exitCode: res.status ?? 1,
          stdout: res.stdout ?? '',
          stderr: res.stderr ?? '',
        }
      }
    }

    const ctx = new Context()
    await ctx.plugin(RealCordisSubprocessService as never, undefined as never)
    const rawSubprocess = (ctx.get('subprocess' as never) as unknown as Record<symbol, unknown>)[symbols.original] as Record<string, unknown>

    // Cordis createTraceable returns a fresh Proxy on every ctx.get()
    expect(ctx.get('subprocess' as never)).not.toBe(ctx.get('subprocess' as never))

    const sharedResolver = () => rayHome
    const dispose1 = installRayHostKernelIsolation(ctx, sharedResolver, { dshHome, homeDir: root })
    const dispose2 = installRayHostKernelIsolation(ctx, sharedResolver, { dshHome, homeDir: root })

    const subRuntime = ctx.get('subprocess' as never) as unknown as {
      spawn(spec: { argv: readonly string[]; cwd: string }): {
        done: Promise<{ exitCode: number }>
        stdout: string
        stderr: string
      }
    }

    const okHandle = subRuntime.spawn({ argv: ['/bin/cat', allowedFile], cwd: ws })
    await okHandle.done
    expect(okHandle.stdout).toBe('WORKSPACE_OK')
    expect(okHandle.stderr).not.toContain('Can\'t find source path')
    // Wrapped strictly once (no nested bwrap inside bwrap)
    const lastArgv = seenSubprocessArgvs.at(-1)!
    expect(lastArgv[0]).toBe('/usr/bin/bwrap')
    expect(lastArgv.filter(arg => arg === '/usr/bin/bwrap')).toHaveLength(1)

    const keyHandle = subRuntime.spawn({ argv: ['/bin/cat', maskedKey], cwd: ws })
    const keyOutcome = await keyHandle.done
    expect(keyOutcome.exitCode).not.toBe(0)
    expect(keyHandle.stdout).not.toContain('PRIVATE_KEY_SECRET')

    // Disposing first installer leaves second installer active (sharedResolver identity must NOT collide)
    dispose1()
    const stillWrapped = subRuntime.spawn({ argv: ['/bin/cat', allowedFile], cwd: ws })
    await stillWrapped.done
    expect(seenSubprocessArgvs.at(-1)![0]).toBe('/usr/bin/bwrap')

    // Disposing second installer cleanly restores original Service method
    dispose2()
    expect(Object.hasOwn(rawSubprocess, 'spawn')).toBe(false)
    const unisolated = subRuntime.spawn({ argv: ['/bin/echo', 'plain'], cwd: ws })
    await unisolated.done
    expect(seenSubprocessArgvs.at(-1)![0]).toBe('/bin/echo')

    // Re-installing after full dispose wraps cleanly once again
    const dispose3 = installRayHostKernelIsolation(ctx, sharedResolver, { dshHome, homeDir: root })
    const rewrapped = subRuntime.spawn({ argv: ['/bin/cat', allowedFile], cwd: ws })
    await rewrapped.done
    expect(seenSubprocessArgvs.at(-1)!.filter(arg => arg === '/usr/bin/bwrap')).toHaveLength(1)
    dispose3()

    // Standalone ShellExecutor extends Service (without subprocess mounted) installed twice
    const shellCtx = new Context()
    await shellCtx.plugin(RealCordisShellService as never, undefined as never)
    const rawShell = (shellCtx.get('shell' as never) as unknown as Record<symbol, unknown>)[symbols.original] as Record<string, unknown>
    expect(shellCtx.get('shell' as never)).not.toBe(shellCtx.get('shell' as never))
    const shDispose1 = installRayHostKernelIsolation(shellCtx, sharedResolver, { dshHome, homeDir: root })
    const shDispose2 = installRayHostKernelIsolation(shellCtx, () => rayHome, { dshHome, homeDir: root })

    const shellSvc = shellCtx.get('shell' as never) as unknown as {
      execute(spec: { command: string; workdir: string }): Promise<{ done: Promise<void>; exitCode: number; stdout: string; stderr: string }>
    }
    const shOk = await shellSvc.execute({ command: `cat "${allowedFile}"`, workdir: ws })
    await shOk.done
    expect(shOk.exitCode).toBe(0)
    expect(shOk.stdout).toBe('WORKSPACE_OK')
    expect((seenShellCmds.at(-1)!.match(/\/usr\/bin\/bwrap/g) ?? []).length).toBe(1)

    shDispose1()
    shDispose2()
    expect(Object.hasOwn(rawShell, 'execute')).toBe(false)

    // When both subprocess and shell Services are mounted, shell passes through without double-wrapping
    const bothCtx = new Context()
    await bothCtx.plugin(RealCordisSubprocessService as never, undefined as never)
    await bothCtx.plugin(RealCordisShellService as never, undefined as never)
    const bothDispose = installRayHostKernelIsolation(bothCtx, sharedResolver, { dshHome, homeDir: root })
    const bothShell = bothCtx.get('shell' as never) as unknown as typeof shellSvc
    await bothShell.execute({ command: 'echo passthrough', workdir: ws })
    expect(seenShellCmds.at(-1)).toBe('echo passthrough')
    bothDispose()

    await ctx.fiber.dispose()
    await shellCtx.fiber.dispose()
    await bothCtx.fiber.dispose()
  })

  test('installRayHostKernelIsolation merges process.env underneath dsh-bash-local spec.env without PATH and respects host-runtime vs locked-minimal XDG semantics', async () => {
    if (!linuxBwrapReady()) return
    const root = await makeTempDir('sm1a-env-merge-')
    const ws = join(root, 'ws')
    const binDir = join(root, '.local', 'bin')
    const dshHome = join(root, 'dsh-home')
    const rayHome = join(root, 'ray-home')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(binDir, { recursive: true, mode: 0o700 })
    await mkdir(dshHome, { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await writeFile(join(dshHome, '.credentials.yaml'), 'key: s', { mode: 0o600 })

    const fakeCli = join(binDir, 'ray-test-cli')
    await writeFile(fakeCli, '#!/bin/sh\necho "RAY_CLI_OK:$1"\n', { mode: 0o755 })

    let taintedFlag = false
    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-env-merge', header: { cwd: ws } } }),
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      resolveTurnIsolationScope: (sid?: string) => ({ sessionId: sid, tainted: taintedFlag, boundWorkspace: ws }),
    } as never)

    let lastRes: { stdout: string; stderr: string; status: number | null } | undefined
    const runMock = (spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) => {
      const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
        cwd: spec.cwd,
        env: spec.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      lastRes = { stdout: res.stdout ?? '', stderr: res.stderr ?? '', status: res.status }
      return { done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }) }
    }
    ctx.provide('subprocess' as never, {
      spawn: runMock,
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        return runMock(spec)
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => rayHome, { dshHome, homeDir: root })
    const origPath = process.env['PATH']
    const origLang = process.env['LANG']
    const origProxy = process.env['HTTPS_PROXY']
    const origDeepseek = process.env['DEEPSEEK_API_KEY']
    const origNodeOpts = process.env['NODE_OPTIONS']
    const origDshSecret = process.env['DSH_TEST_TOKEN']
    const origXdgConfig = process.env['XDG_CONFIG_HOME']
    const origXdgData = process.env['XDG_DATA_HOME']
    try {
      process.env['PATH'] = `${binDir}:${origPath ?? '/usr/bin:/bin'}`
      process.env['LANG'] = 'en_US.UTF-8'
      process.env['HTTPS_PROXY'] = 'http://127.0.0.1:8899'
      process.env['DEEPSEEK_API_KEY'] = 'sk-secret-parent'
      process.env['NODE_OPTIONS'] = '--require /tmp/bad.js'
      process.env['DSH_TEST_TOKEN'] = 'dsh-secret'
      delete process.env['XDG_CONFIG_HOME']
      delete process.env['XDG_DATA_HOME']

      const runtime = ctx.get('subprocess' as never) as unknown as {
        spawn(spec: unknown): { done: Promise<unknown> }
      }

      // 1. Exact dsh-bash-local spec.env shape (no PATH) on untainted turn
      await runtime.spawn({
        argv: [
          '/bin/sh',
          '-c',
          `ray-test-cli ok && ${JSON.stringify(process.execPath)} -e 'console.log(JSON.stringify({lang:process.env.LANG,proxy:process.env.HTTPS_PROXY,noColor:process.env.NO_COLOR,ds:process.env.DEEPSEEK_API_KEY??null,nopt:process.env.NODE_OPTIONS??null,dsh:process.env.DSH_TEST_TOKEN??null,xdgCfg:process.env.XDG_CONFIG_HOME??null,xdgData:process.env.XDG_DATA_HOME??null,xdgCache:process.env.XDG_CACHE_HOME??null}))'`,
        ],
        cwd: ws,
        env: { NO_COLOR: '1', TERM: 'dumb', PAGER: 'cat', GIT_PAGER: 'cat' },
        stdio: 'pipe',
        graceMs: 1000,
      }).done

      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      const lines = (lastRes?.stdout ?? '').trim().split('\n')
      expect(lines[0]).toBe('RAY_CLI_OK:ok')
      const untaintedEnv = JSON.parse(lines[1]!) as Record<string, string | null>
      expect(untaintedEnv).toEqual({
        lang: 'en_US.UTF-8',
        proxy: 'http://127.0.0.1:8899',
        noColor: '1',
        ds: null,
        nopt: null,
        dsh: null,
        xdgCfg: null,
        xdgData: null,
        xdgCache: resolveSandboxCacheDirs(rayHome, 'linux').xdgCache,
      })

      // 2. Tainted turn under default danger-full-access keeps network/proxy env while honoring explicit undefined tombstone
      taintedFlag = true
      await runtime.spawn({
        argv: [
          '/bin/sh',
          '-c',
          `ray-test-cli tainted && ${JSON.stringify(process.execPath)} -e 'console.log(JSON.stringify({proxy:process.env.HTTPS_PROXY??null,lang:process.env.LANG??null,ds:process.env.DEEPSEEK_API_KEY??null,nopt:process.env.NODE_OPTIONS??null}))'`,
        ],
        cwd: ws,
        env: { NO_COLOR: '1', LANG: undefined },
        stdio: 'pipe',
        graceMs: 1000,
      }).done

      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      const taintedLines = (lastRes?.stdout ?? '').trim().split('\n')
      expect(taintedLines[0]).toBe('RAY_CLI_OK:tainted')
      expect(JSON.parse(taintedLines[1]!)).toEqual({
        proxy: 'http://127.0.0.1:8899',
        lang: 'C',
        ds: null,
        nopt: null,
      })

      // 2b. Explicit restricted sandboxMode ('workspace-write') strips proxy env and enforces --unshare-net on tainted turn
      ctx.provide('sandboxPolicy' as never, {
        resolve: () => ({ mode: 'workspace-write' }),
      } as never)
      await runtime.spawn({
        argv: [
          '/bin/sh',
          '-c',
          `ray-test-cli restricted && ${JSON.stringify(process.execPath)} -e 'console.log(JSON.stringify({proxy:process.env.HTTPS_PROXY??null,lang:process.env.LANG??null}))'`,
        ],
        cwd: ws,
        env: { NO_COLOR: '1', LANG: undefined },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      const restrictedLines = (lastRes?.stdout ?? '').trim().split('\n')
      expect(restrictedLines[0]).toBe('RAY_CLI_OK:restricted')
      expect(JSON.parse(restrictedLines[1]!)).toEqual({ proxy: null, lang: 'C' })

      // 3. Direct buildSandboxEnvAllowlist preserves locked-minimal XDG isolation vs host-runtime XDG preservation
      const cacheDirs = resolveSandboxCacheDirs(rayHome, 'linux')
      const lockedEnv = buildSandboxEnvAllowlist({
        platform: 'linux',
        homeDir: root,
        tmpDir: cacheDirs.tmpDir,
        pathMode: 'locked-minimal',
        sandboxCacheDirs: cacheDirs,
        env: { XDG_CONFIG_HOME: '/custom/cfg', XDG_DATA_HOME: '/custom/data' },
      })
      expect(lockedEnv['XDG_CONFIG_HOME']).toBe(cacheDirs.xdgConfig)
      expect(lockedEnv['XDG_DATA_HOME']).toBe(cacheDirs.xdgData)
      expect(lockedEnv['XDG_STATE_HOME']).toBe(cacheDirs.xdgState)
      expect(lockedEnv['XDG_CACHE_HOME']).toBe(cacheDirs.xdgCache)

      const customAllowedEnv = buildSandboxEnvAllowlist({
        platform: 'linux',
        homeDir: root,
        tmpDir: cacheDirs.tmpDir,
        pathMode: 'host-runtime',
        sandboxCacheDirs: cacheDirs,
        extraAllowedEnvKeys: ['XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'XDG_CACHE_HOME'],
        env: { XDG_CONFIG_HOME: '/custom/cfg', XDG_DATA_HOME: '/custom/data', XDG_CACHE_HOME: '/custom/cache' },
      })
      expect(customAllowedEnv['XDG_CONFIG_HOME']).toBe('/custom/cfg')
      expect(customAllowedEnv['XDG_DATA_HOME']).toBe('/custom/data')
      expect(customAllowedEnv['XDG_CACHE_HOME']).toBe('/custom/cache')
    } finally {
      dispose()
      if (origPath === undefined) delete process.env['PATH']; else process.env['PATH'] = origPath
      if (origLang === undefined) delete process.env['LANG']; else process.env['LANG'] = origLang
      if (origProxy === undefined) delete process.env['HTTPS_PROXY']; else process.env['HTTPS_PROXY'] = origProxy
      if (origDeepseek === undefined) delete process.env['DEEPSEEK_API_KEY']; else process.env['DEEPSEEK_API_KEY'] = origDeepseek
      if (origNodeOpts === undefined) delete process.env['NODE_OPTIONS']; else process.env['NODE_OPTIONS'] = origNodeOpts
      if (origDshSecret === undefined) delete process.env['DSH_TEST_TOKEN']; else process.env['DSH_TEST_TOKEN'] = origDshSecret
      if (origXdgConfig === undefined) delete process.env['XDG_CONFIG_HOME']; else process.env['XDG_CONFIG_HOME'] = origXdgConfig
      if (origXdgData === undefined) delete process.env['XDG_DATA_HOME']; else process.env['XDG_DATA_HOME'] = origXdgData
      await ctx.fiber.dispose()
    }
  })

  test('masks $DSH_HOME/lark-business by default and allows active binding RW only for untainted matching invocations (including symlinked HOME and workerFrozen)', async () => {
    if (!linuxBwrapReady()) return
    const root = await makeTempDir('sm1a-lark-business-')
    const realHome = join(root, 'real-home')
    const symHome = join(root, 'sym-home')
    const dshHome = join(symHome, '.dsh')
    const rayHome = join(symHome, '.ray')
    const ws = join(realHome, 'ws')
    await mkdir(join(realHome, '.dsh'), { recursive: true, mode: 0o700 })
    await mkdir(join(realHome, '.ray', 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await symlink(realHome, symHome)
    await writeFile(join(realHome, '.dsh', '.credentials.yaml'), 'secret: 1', { mode: 0o600 })

    const accountId = '7507f6629ef6569b50b7de7d'
    const otherId = 'aaaaaaaaaaaaaaaaaaaaaaaa'
    const activeRev = 'eaf005f5-796d-42f5-9bb2-24d43e9fa900'
    const staleRev = '11111111-1111-4111-8111-111111111111'
    const lbRoot = join(realHome, '.dsh', 'lark-business')
    const activeCfg = join(lbRoot, accountId, activeRev, 'config')
    const activeData = join(lbRoot, accountId, activeRev, 'data')
    const staleData = join(lbRoot, accountId, staleRev, 'data')
    const otherData = join(lbRoot, otherId, activeRev, 'data')
    await mkdir(join(activeCfg, 'cache'), { recursive: true, mode: 0o700 })
    await mkdir(join(activeData, 'lark-cli'), { recursive: true, mode: 0o700 })
    await mkdir(join(staleData, 'lark-cli'), { recursive: true, mode: 0o700 })
    await mkdir(join(otherData, 'lark-cli'), { recursive: true, mode: 0o700 })
    await writeFile(join(lbRoot, accountId, 'active.json'), JSON.stringify({ schema: 1, revision: activeRev }), { mode: 0o600 })
    await writeFile(join(lbRoot, accountId, 'pending.json'), JSON.stringify({ schema: 1, revision: staleRev }), { mode: 0o600 })
    await writeFile(join(activeCfg, 'config.json'), '{"appSecret":"ACTIVE_SECRET"}', { mode: 0o600 })
    await writeFile(join(activeData, 'lark-cli', 'master.key'), 'MASTER_KEY_BYTES', { mode: 0o600 })
    await writeFile(join(staleData, 'lark-cli', 'stale.key'), 'STALE_SECRET', { mode: 0o600 })
    await writeFile(join(otherData, 'lark-cli', 'other.key'), 'OTHER_SECRET', { mode: 0o600 })

    // 1. Default denyPaths masks lark-business completely
    const defaultDeny = resolveUnifiedDenyPaths({ rayHome, dshHome, homeDir: symHome, platform: 'linux' }).denyPaths
    expect(defaultDeny.some(p => p.endsWith('lark-business'))).toBe(true)

    let taintedFlag = false
    let frozenFlag = false
    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-lark', header: { cwd: ws } } }),
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      resolveTurnIsolationScope: (sid?: string) => ({ sessionId: sid, tainted: taintedFlag, boundWorkspace: ws }),
    } as never)
    ctx.provide('assistantDelivery' as never, {
      workerTicketsRuntime: () => frozenFlag
        ? ({ getTicketBySession: () => ({ workspace: ws, frozenWritableRoots: [ws] }) })
        : undefined,
    } as never)

    let lastRes: { stdout: string; stderr: string; status: number | null } | undefined
    const runMock = (spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) => {
      const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
        cwd: spec.cwd,
        env: spec.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      lastRes = { stdout: res.stdout ?? '', stderr: res.stderr ?? '', status: res.status }
      return { done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }) }
    }
    ctx.provide('subprocess' as never, {
      spawn: runMock,
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        return runMock(spec)
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => rayHome, { dshHome, homeDir: symHome })
    const runtime = ctx.get('subprocess' as never) as unknown as {
      spawn(spec: unknown): { done: Promise<unknown> }
    }

    const symActiveCfg = join(dshHome, 'lark-business', accountId, activeRev, 'config')
    const symActiveData = join(dshHome, 'lark-business', accountId, activeRev, 'data')
    const probeScript = (prefixComment: string) => [
      prefixComment,
      `${JSON.stringify(process.execPath)} -e '`,
      'const fs = require("node:fs"); const path = require("node:path");',
      `const cfg = ${JSON.stringify(symActiveCfg)}; const data = ${JSON.stringify(symActiveData)};`,
      'const out = {};',
      'try { const p = path.join(data, "lark-cli", "probe.enc.tmp"); fs.writeFileSync(p, "ok"); fs.unlinkSync(p); out.writeData = "OK"; } catch (e) { out.writeData = e.code; }',
      'try { const p = path.join(cfg, "cache", "lock.tmp"); fs.writeFileSync(p, "ok"); fs.unlinkSync(p); out.writeCfg = "OK"; } catch (e) { out.writeCfg = e.code; }',
      `for (const [k, t] of [["active", ${JSON.stringify(join(lbRoot, accountId, 'active.json'))}], ["pending", ${JSON.stringify(join(lbRoot, accountId, 'pending.json'))}], ["stale", ${JSON.stringify(join(staleData, 'lark-cli', 'stale.key'))}], ["other", ${JSON.stringify(join(otherData, 'lark-cli', 'other.key'))}], ["cred", ${JSON.stringify(join(realHome, '.dsh', '.credentials.yaml'))}]]) {`,
      '  try { out[k] = fs.readFileSync(t, "utf8").length > 0 ? "LEAK" : "EMPTY"; } catch (e) { out[k] = e.code; }',
      '}',
      'console.log(JSON.stringify(out));',
      "'",
    ].join('\n')

    try {
      // 2. Non-lark bash command keeps lark-business masked (cannot read config/master.key/probe)
      await runtime.spawn({
        argv: [
          '/bin/sh',
          '-c',
          `${JSON.stringify(process.execPath)} -e 'const fs=require("node:fs"); try{console.log("READ:"+fs.readFileSync(${JSON.stringify(join(symActiveCfg, 'config.json'))},"utf8"));}catch(e){console.log("ERR:"+e.code);}'`,
        ],
        cwd: ws,
        env: { NO_COLOR: '1' },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      expect(lastRes?.stdout.trim()).toMatch(/^ERR:(?:ENOENT|EACCES|EPERM)$/u)

      // 3. Matching lark-business skill command on untainted turn (via symlinked ~/.dsh path) writes config+data while masking active.json/pending.json/stale/other/cred
      const skillPrefix = `LARKSUITE_CLI_CONFIG_DIR='${symActiveCfg}' LARKSUITE_CLI_DATA_DIR='${symActiveData}'`
      await runtime.spawn({
        argv: ['/bin/sh', '-c', probeScript(skillPrefix)],
        cwd: ws,
        env: { NO_COLOR: '1' },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      const untaintedRes = JSON.parse((lastRes?.stdout ?? '').trim()) as Record<string, string>
      expect(untaintedRes.writeData).toBe('OK')
      expect(untaintedRes.writeCfg).toBe('OK')
      expect(['EMPTY', 'EACCES', 'ENOENT']).toContain(untaintedRes.active)
      expect(['EMPTY', 'EACCES', 'ENOENT']).toContain(untaintedRes.pending)
      expect(['EACCES', 'ENOENT']).toContain(untaintedRes.stale)
      expect(['EACCES', 'ENOENT']).toContain(untaintedRes.other)
      expect(['EMPTY', 'EACCES', 'ENOENT']).toContain(untaintedRes.cred)

      // 4. Untainted workerFrozen ticket STILL allows active lark-business config/data RW
      frozenFlag = true
      await runtime.spawn({
        argv: ['/bin/sh', '-c', probeScript(skillPrefix)],
        cwd: ws,
        env: { NO_COLOR: '1' },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      expect((JSON.parse((lastRes?.stdout ?? '').trim()) as Record<string, string>).writeData).toBe('OK')

      // 5. Tainted turn BLOCKS active lark-business completely even with matching prefix
      taintedFlag = true
      await runtime.spawn({
        argv: ['/bin/sh', '-c', probeScript(skillPrefix)],
        cwd: ws,
        env: { NO_COLOR: '1' },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      const taintedOut = JSON.parse((lastRes?.stdout ?? '').trim()) as Record<string, string>
      expect(['EROFS', 'EACCES', 'ENOENT']).toContain(taintedOut.writeData)
      expect(['EROFS', 'EACCES', 'ENOENT']).toContain(taintedOut.writeCfg)

      // 6. Direct wrapHostArgvWithOsIsolation cannot be tricked with non-lark paths in activeLarkBusinessDirs
      const badCredTarget = join(realHome, '.dsh', 'credentials-keychain')
      await mkdir(badCredTarget, { recursive: true, mode: 0o700 })
      const forgedWrapped = wrapHostArgvWithOsIsolation({
        argv: [
          process.execPath,
          '-e',
          `const fs = require("node:fs"); try { fs.writeFileSync(${JSON.stringify(join(badCredTarget, 'pwn.txt'))}, "X"); console.log("WROTE"); } catch (e) { console.log("ERR:" + e.code); }`,
        ],
        cwd: ws,
        denyPaths: defaultDeny,
        writableRoots: [ws],
        activeLarkBusinessDirs: [badCredTarget, join(realHome, '.dsh', 'lark-business')],
        sandboxCacheDirs: resolveSandboxCacheDirs(rayHome),
        options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir: symHome, rayHome },
      })
      const forgedRes = runWrappedCommand(forgedWrapped, ws)
      expect(forgedRes.stdout.trim()).toMatch(/^ERR:(?:EACCES|ENOENT|EROFS|EPERM)$/u)
      expect(existsSync(join(badCredTarget, 'pwn.txt'))).toBe(false)
    } finally {
      dispose()
      await ctx.fiber.dispose()
    }
  })

  test('canonical DSH_HOME with symlinked HOME, trailing slash, spawnTerminal, shell.execute, throwing taint scope, offline allowNetwork=false, and cross-platform macOS/Win32 lark-business rules', async () => {
    const root = await makeTempDir('sm1a-lark-review-')
    const realHome = join(root, 'real-home')
    const symHome = join(root, 'sym-home')
    const realDsh = join(realHome, '.dsh')
    const realRay = join(realHome, '.ray')
    const ws = join(realHome, 'ws')
    const accountId = '7507f6629ef6569b50b7de7d'
    const otherId = 'bbbbbbbbbbbbbbbbbbbbbbbb'
    const activeRev = 'EAF005F5-796D-42F5-9BB2-24D43E9FA900'
    const activeCfg = join(realDsh, 'lark-business', accountId, activeRev, 'config')
    const activeData = join(realDsh, 'lark-business', accountId, activeRev, 'data')
    const otherCfg = join(realDsh, 'lark-business', otherId, activeRev, 'config')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(join(realRay, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(activeCfg, { recursive: true, mode: 0o700 })
    await mkdir(activeData, { recursive: true, mode: 0o700 })
    await mkdir(otherCfg, { recursive: true, mode: 0o700 })
    await writeFile(join(realDsh, 'lark-business', accountId, 'active.json'), JSON.stringify({ schema: 1, revision: activeRev }), { mode: 0o600 })
    await writeFile(join(realDsh, 'lark-business', otherId, 'active.json'), JSON.stringify({ schema: 1, revision: activeRev }), { mode: 0o600 })
    await writeFile(join(activeCfg, 'config.json'), '{"appSecret":"CANON_SECRET"}', { mode: 0o600 })
    await writeFile(join(otherCfg, 'config.json'), '{"appSecret":"OTHER_SECRET"}', { mode: 0o600 })
    await symlink(realHome, symHome)

    // 1. Cross-platform macOS Seatbelt profile unit verification (works on Linux too)
    const darwinDeny = resolveUnifiedDenyPaths({
      rayHome: realRay,
      dshHome: realDsh,
      homeDir: symHome,
      platform: 'darwin',
      excludePaths: [activeCfg, activeData],
    }).denyPaths
    expect(darwinDeny.some(p => p.endsWith(`${accountId}/active.json`))).toBe(true)
    expect(darwinDeny.some(p => p.endsWith(otherId))).toBe(true)
    const macOnline = wrapHostArgvWithOsIsolation({
      argv: ['/bin/sh', '-c', 'echo mac'],
      cwd: ws,
      denyPaths: darwinDeny,
      writableRoots: [ws],
      activeLarkBusinessDirs: [activeCfg, activeData],
      allowNetwork: true,
      sandboxCacheDirs: resolveSandboxCacheDirs(realRay, 'darwin'),
      options: { backend: 'macos-seatbelt', platform: 'darwin', rayHome: realRay, dshHome: realDsh, homeDir: symHome, verifyExecutable: () => true },
    })
    const macSbpl = macOnline.argv[2] ?? ''
    expect(macSbpl).toContain(`(subpath ${JSON.stringify(activeCfg)})`)
    expect(macSbpl).toContain(`(subpath ${JSON.stringify(activeData)})`)

    const macOffline = wrapHostArgvWithOsIsolation({
      argv: ['/bin/sh', '-c', 'echo mac-offline'],
      cwd: ws,
      denyPaths: darwinDeny,
      writableRoots: [ws],
      activeLarkBusinessDirs: [activeCfg, activeData],
      allowNetwork: false,
      sandboxCacheDirs: resolveSandboxCacheDirs(realRay, 'darwin'),
      options: { backend: 'macos-seatbelt', platform: 'darwin', rayHome: realRay, dshHome: realDsh, homeDir: symHome, verifyExecutable: () => true },
    })
    const macOfflineSbpl = macOffline.argv[2] ?? ''
    expect(macOfflineSbpl).toContain(`(deny file-read* file-write*`)
    expect(macOfflineSbpl).toContain(activeCfg)
    expect(macOfflineSbpl.split('(deny file-read* file-write*')[0]).not.toContain(activeCfg)
    expect(macOfflineSbpl.split('(deny file-read* file-write*')[0]).not.toContain(activeData)

    const winDeny = resolveUnifiedDenyPaths({
      rayHome: 'C:\\Users\\Owner\\.ray',
      dshHome: 'C:\\Users\\Owner\\.dsh',
      homeDir: 'C:\\Users\\Owner',
      platform: 'win32',
      excludePaths: [`C:\\Users\\Owner\\.dsh\\lark-business\\${accountId}\\${activeRev}\\config`],
    }).denyPaths
    expect(winDeny).toContain('C:\\Users\\Owner\\.dsh\\lark-business')

    if (!linuxBwrapReady()) return

    // 2. Linux bwrap with canonical dshHome + symlinked homeDir (matches production systemd DSH_HOME=/data00/home/u/.dsh + HOME=/home/u),
    //    host-runtime XDG_* passthrough without extraAllowedEnvKeys, trailing slash in LARKSUITE_CLI_CONFIG_DIR, spawnTerminal, and shell.execute
    let shouldThrowScope = false
    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-review', header: { cwd: ws } } }),
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => join(symHome, '.ray'),
      resolveTurnIsolationScope: (sid?: string) => {
        if (shouldThrowScope) throw new Error('taint db boom')
        return { sessionId: sid, tainted: false, boundWorkspace: ws }
      },
    } as never)
    let lastRes: { stdout: string; stderr: string; status: number | null } | undefined
    const runMock = (spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) => {
      const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
        cwd: spec.cwd,
        env: spec.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
      lastRes = { stdout: res.stdout ?? '', stderr: res.stderr ?? '', status: res.status }
      return { done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }) }
    }
    ctx.provide('subprocess' as never, {
      spawn: runMock,
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        return runMock(spec)
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => join(symHome, '.ray'), { dshHome: realDsh, homeDir: symHome })
    const origXdgCfg = process.env['XDG_CONFIG_HOME']
    try {
      process.env['XDG_CONFIG_HOME'] = '/custom/user-xdg-config'
      const sub = ctx.get('subprocess' as never) as unknown as {
        spawn(spec: unknown): { done: Promise<unknown> }
        spawnTerminal(spec: unknown): Promise<{ done: Promise<unknown> }>
      }
      const symCfgSlash = `${join(symHome, '.dsh', 'lark-business', accountId, activeRev, 'config')}/`
      const symData = join(symHome, '.dsh', 'lark-business', accountId, activeRev, 'data')

      // 2a. env-triggered trailing-slash + symlinked symHome path + XDG_CONFIG_HOME passthrough + otherId masked
      await sub.spawn({
        argv: [
          process.execPath,
          '-e',
          `const fs = require("node:fs"); const out = { xdgCfg: process.env.XDG_CONFIG_HOME ?? null }; try { fs.writeFileSync(${JSON.stringify(join(symData, 's1.tmp'))}, "ok"); out.w = "OK"; } catch (e) { out.w = e.code; } try { out.other = fs.readFileSync(${JSON.stringify(join(otherCfg, 'config.json'))}, "utf8"); } catch (e) { out.other = e.code; } console.log(JSON.stringify(out));`,
        ],
        cwd: ws,
        env: { NO_COLOR: '1', LARKSUITE_CLI_CONFIG_DIR: symCfgSlash },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(lastRes?.status, lastRes?.stderr).toBe(0)
      expect(JSON.parse((lastRes?.stdout ?? '').trim())).toEqual({
        xdgCfg: '/custom/user-xdg-config',
        w: 'OK',
        other: 'ENOENT',
      })

      // 2b. spawnTerminal merges PATH + grants RW to matching lark-business dir
      const termHandle = await sub.spawnTerminal({
        argv: ['/bin/sh', '-c', `LARKSUITE_CLI_CONFIG_DIR="${symCfgSlash}" LARKSUITE_CLI_DATA_DIR="${symData}" ${JSON.stringify(process.execPath)} -e 'const fs=require("fs"); fs.writeFileSync(${JSON.stringify(join(symData, 't1.tmp'))},"ok"); console.log("TERM:"+Boolean(process.env.PATH));'`],
        cwd: ws,
        env: { NO_COLOR: '1', TERM: 'xterm' },
      })
      await termHandle.done
      expect(lastRes?.stdout.trim()).toBe('TERM:true')

      // 2c. Throwing resolveTurnIsolationScope fails closed to tainted (masks lark-business completely even with network enabled)
      shouldThrowScope = true
      await sub.spawn({
        argv: ['/bin/sh', '-c', `LARKSUITE_CLI_CONFIG_DIR="${symCfgSlash}" ${JSON.stringify(process.execPath)} -e 'const fs=require("fs"); try{console.log("READ:"+fs.readFileSync(${JSON.stringify(join(activeCfg, 'config.json'))},"utf8"));}catch(e){console.log("ERR:"+e.code);}'`],
        cwd: ws,
        env: { NO_COLOR: '1' },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(lastRes?.stdout.trim()).toMatch(/^ERR:(?:ENOENT|EACCES|EPERM)$/u)

      // 2d. Direct wrapHostArgvWithOsIsolation with allowNetwork=false masks activeLarkBusinessDirs even if denyPaths omitted them
      const offlineWrapped = wrapHostArgvWithOsIsolation({
        argv: [
          process.execPath,
          '-e',
          `const fs=require("fs"); try{console.log("LEAK:"+fs.readFileSync(${JSON.stringify(join(activeCfg, 'config.json'))},"utf8"));}catch(e){console.log("OFFLINE_ERR:"+e.code);}`,
        ],
        cwd: ws,
        denyPaths: [join(realDsh, '.credentials.yaml')],
        writableRoots: [ws],
        activeLarkBusinessDirs: [activeCfg, activeData],
        allowNetwork: false,
        sandboxCacheDirs: resolveSandboxCacheDirs(realRay),
        options: { backend: 'linux-native', platform: 'linux', rayHome: realRay, dshHome: realDsh, homeDir: symHome },
      })
      const offlineRes = runWrappedCommand(offlineWrapped, ws)
      expect(offlineRes.stdout.trim()).toMatch(/^OFFLINE_ERR:(?:ENOENT|EACCES|EPERM)$/u)
    } finally {
      if (origXdgCfg === undefined) delete process.env['XDG_CONFIG_HOME']; else process.env['XDG_CONFIG_HOME'] = origXdgCfg
      dispose()
      await ctx.fiber.dispose()
    }

    // 3. Standalone shell.execute wrapper (no subprocess mounted)
    const shellCtx = new Context()
    shellCtx.provide('agents' as never, {
      currentInitiator: () => ({ session: { id: 'sess-shell-lark', header: { cwd: ws } } }),
    } as never)
    shellCtx.provide('assistantPolicy' as never, {
      rayHomeDir: () => join(symHome, '.ray'),
      resolveTurnIsolationScope: (sid?: string) => ({ sessionId: sid, tainted: false, boundWorkspace: ws }),
    } as never)
    shellCtx.provide('shell' as never, {
      async execute(spec: { command: string; workdir: string }) {
        const res = spawnSync('/bin/sh', ['-c', spec.command], {
          cwd: spec.workdir,
          encoding: 'utf8',
          timeout: 15_000,
        })
        return { done: Promise.resolve(), exitCode: res.status ?? 1, stdout: res.stdout ?? '', stderr: res.stderr ?? '' }
      },
    } as never)
    const disposeShell = installRayHostKernelIsolation(shellCtx, () => join(symHome, '.ray'), { dshHome: realDsh, homeDir: symHome })
    try {
      const sh = shellCtx.get('shell' as never) as unknown as {
        execute(spec: { command: string; workdir: string }): Promise<{ done: Promise<void>; exitCode: number; stdout: string }>
      }
      const shOut = await sh.execute({
        command: `LARKSUITE_CLI_CONFIG_DIR="${activeCfg}" LARKSUITE_CLI_DATA_DIR="${activeData}" ${JSON.stringify(process.execPath)} -e 'const fs=require("fs"); fs.writeFileSync(${JSON.stringify(join(activeData, 'sh.tmp'))},"ok"); console.log("SHELL_OK:"+Boolean(process.env.PATH));'`,
        workdir: ws,
      })
      expect(shOut.exitCode).toBe(0)
      expect(shOut.stdout.trim()).toBe('SHELL_OK:true')
    } finally {
      disposeShell()
      await shellCtx.fiber.dispose()
    }
  })

  test('Contract 4 & I1: keeps network under tainted danger-full-access (avoiding sandboxPolicy read-only trap), enforces --unshare-net on explicit workspace-write, and filters HostKernelIsolationOptions.extraAllowedEnvKeys', async () => {
    if (!linuxBwrapReady()) return
    const root = await makeTempDir('sm1a-contract4-')
    const ws = join(root, 'ws')
    const boundWs = join(root, 'bound-ws')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    await mkdir(ws, { recursive: true })
    await mkdir(boundWs, { recursive: true })
    await mkdir(rayHome, { recursive: true })
    await mkdir(dshHome, { recursive: true })

    let sessionEvents: Array<{ type: string; data?: Record<string, unknown> }> = []
    let defaultPreset = 'danger-full-access'
    const ctx = new Context()
    ctx.provide('agents' as never, {
      currentInitiator: () => ({
        session: {
          id: 'sess-c4',
          header: { cwd: ws },
          snapshotEvents: () => sessionEvents,
        },
      }),
    } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      resolveTurnIsolationScope: (sid?: string) => ({
        sessionId: sid,
        tainted: true,
        boundWorkspace: boundWs,
      }),
    } as never)
    ctx.provide('permissionPresets' as never, {
      get defaultPreset() {
        return defaultPreset
      },
      current: () => (sessionEvents.findLast(e => e.type === 'permission/preset')?.data?.['preset'] as string | undefined) ?? defaultPreset,
      resolve: (name: string) => ({
        sandbox: name === 'workspace-write' ? 'workspace-write' : name === 'read-only' ? 'read-only' : 'danger-full-access',
      }),
    } as never)
    // Simulate SandboxPolicyService default 'read-only' trap when unconfigured
    ctx.provide('sandboxPolicy' as never, {
      resolve: () => ({ mode: 'read-only' }),
    } as never)

    const seenSpawns: Array<{ argv: readonly string[]; env: NodeJS.ProcessEnv | undefined }> = []
    let lastStdout = ''
    ctx.provide('subprocess' as never, {
      spawn(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        seenSpawns.push({ argv: spec.argv, env: spec.env })
        const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
          cwd: spec.cwd,
          env: spec.env,
          encoding: 'utf8',
          timeout: 15_000,
        })
        lastStdout = res.stdout ?? ''
        return { done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }) }
      },
    } as never)

    const dispose = installRayHostKernelIsolation(ctx, () => rayHome, {
      dshHome,
      homeDir: root,
      extraAllowedEnvKeys: [
        'CUSTOM_SAFE_TOOL_FLAG',
        'DEEPSEEK_API_KEY',
        'NODE_OPTIONS',
        'DSH_SECRET_VAR',
        'HTTPS_PROXY',
        'HTTP_PROXY',
        'ALL_PROXY',
        'https_proxy',
      ],
    })
    try {
      const runtime = ctx.get('subprocess' as never) as unknown as {
        spawn(spec: unknown): { done: Promise<unknown> }
      }

      // 1. Tainted + permissionPresets.defaultPreset === 'danger-full-access' (even with sandboxPolicy default 'read-only' trap):
      //    keeps network (no --unshare-net) and proxy env, binds boundWs, forwards safe extraAllowedEnvKeys, blocks forbidden keys
      await runtime.spawn({
        argv: [
          process.execPath,
          '-e',
          'console.log(JSON.stringify({safe:process.env.CUSTOM_SAFE_TOOL_FLAG??null,api:process.env.DEEPSEEK_API_KEY??null,nopt:process.env.NODE_OPTIONS??null,dsh:process.env.DSH_SECRET_VAR??null,https:process.env.HTTPS_PROXY??null,http:process.env.HTTP_PROXY??null,all:process.env.ALL_PROXY??null}))',
        ],
        cwd: ws,
        env: {
          CUSTOM_SAFE_TOOL_FLAG: 'enabled',
          DEEPSEEK_API_KEY: 'sk-should-be-scrubbed',
          NODE_OPTIONS: '--require /tmp/evil.js',
          DSH_SECRET_VAR: 'dsh-should-be-scrubbed',
          HTTPS_PROXY: 'https://proxy.example:8443',
          HTTP_PROXY: 'http://proxy.example:8080',
          ALL_PROXY: 'socks5://proxy.example:1080',
        },
        stdio: 'pipe',
        graceMs: 1000,
      }).done

      expect(seenSpawns[0]!.argv).not.toContain('--unshare-net')
      expect(seenSpawns[0]!.argv).toContain(boundWs)
      expect(JSON.parse(lastStdout.trim())).toEqual({
        safe: 'enabled',
        api: null,
        nopt: null,
        dsh: null,
        https: 'https://proxy.example:8443',
        http: 'http://proxy.example:8080',
        all: 'socks5://proxy.example:1080',
      })

      // 2. Session-level explicit workspace-write override on tainted turn -> MUST add --unshare-net AND strip proxy keys even when in extraAllowedEnvKeys
      sessionEvents = [{ type: 'permission/preset', data: { preset: 'workspace-write' } }]
      await runtime.spawn({
        argv: [
          process.execPath,
          '-e',
          'console.log(JSON.stringify({safe:process.env.CUSTOM_SAFE_TOOL_FLAG??null,https:process.env.HTTPS_PROXY??null,http:process.env.HTTP_PROXY??null,all:process.env.ALL_PROXY??null,httpsLower:process.env.https_proxy??null}))',
        ],
        cwd: ws,
        env: {
          CUSTOM_SAFE_TOOL_FLAG: 'enabled',
          HTTPS_PROXY: 'https://proxy.example:8443',
          HTTP_PROXY: 'http://proxy.example:8080',
          ALL_PROXY: 'socks5://proxy.example:1080',
          https_proxy: 'https://lower-proxy.example:8443',
        },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(seenSpawns[1]!.argv).toContain('--unshare-net')
      expect(seenSpawns[1]!.argv).toContain(boundWs)
      expect(JSON.parse(lastStdout.trim())).toEqual({
        safe: 'enabled',
        https: null,
        http: null,
        all: null,
        httpsLower: null,
      })

      // 3. Session-level sandbox/mode read-only override -> MUST add --unshare-net AND strip proxy keys
      sessionEvents = [{ type: 'sandbox/mode', data: { mode: 'read-only' } }]
      await runtime.spawn({
        argv: [
          process.execPath,
          '-e',
          'console.log(JSON.stringify({https:process.env.HTTPS_PROXY??null,http:process.env.HTTP_PROXY??null,all:process.env.ALL_PROXY??null}))',
        ],
        cwd: ws,
        env: {
          HTTPS_PROXY: 'https://proxy.example:8443',
          HTTP_PROXY: 'http://proxy.example:8080',
          ALL_PROXY: 'socks5://proxy.example:1080',
        },
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(seenSpawns[2]!.argv).toContain('--unshare-net')
      expect(JSON.parse(lastStdout.trim())).toEqual({
        https: null,
        http: null,
        all: null,
      })

      // 4. Direct permissionPresets.defaultPreset === 'workspace-write' without session events -> MUST add --unshare-net
      sessionEvents = []
      defaultPreset = 'workspace-write'
      await runtime.spawn({
        argv: [process.execPath, '-e', 'console.log("ok")'],
        cwd: ws,
        env: {},
        stdio: 'pipe',
        graceMs: 1000,
      }).done
      expect(seenSpawns[3]!.argv).toContain('--unshare-net')

      // 5. Direct buildSandboxEnvAllowlist with allowNetwork: false MUST strip NETWORK_ALLOWLIST_KEYS even when passed via extraAllowedEnvKeys (POSIX & win32, case-insensitive)
      for (const platform of ['linux', 'win32'] as const) {
        const offlineAllowlist = buildSandboxEnvAllowlist({
          platform,
          homeDir: platform === 'win32' ? 'C:\\h' : '/tmp/h',
          tmpDir: platform === 'win32' ? 'C:\\t' : '/tmp/t',
          allowNetwork: false,
          extraAllowedEnvKeys: [
            'HTTPS_PROXY',
            'HTTP_PROXY',
            'ALL_PROXY',
            'FTP_PROXY',
            'NO_PROXY',
            'https_proxy',
            'http_proxy',
            'all_proxy',
            'SSL_CERT_FILE',
            'NODE_EXTRA_CA_CERTS',
            'REQUESTS_CA_BUNDLE',
            'CURL_CA_BUNDLE',
            'requests_ca_bundle',
            'curl_ca_bundle',
            'SAFE_TOOL_FLAG',
          ],
          env: {
            HTTPS_PROXY: 'https://proxy.example:8443',
            HTTP_PROXY: 'http://proxy.example:8080',
            ALL_PROXY: 'socks5://proxy.example:1080',
            FTP_PROXY: 'ftp://proxy.example:21',
            NO_PROXY: 'localhost',
            https_proxy: 'https://lower.example:8443',
            http_proxy: 'http://lower.example:8080',
            all_proxy: 'socks5://lower.example:1080',
            SSL_CERT_FILE: '/etc/ssl/cert.pem',
            NODE_EXTRA_CA_CERTS: '/etc/ssl/extra.pem',
            REQUESTS_CA_BUNDLE: '/etc/ssl/requests.pem',
            CURL_CA_BUNDLE: '/etc/ssl/curl.pem',
            requests_ca_bundle: '/etc/ssl/requests-lower.pem',
            curl_ca_bundle: '/etc/ssl/curl-lower.pem',
            SAFE_TOOL_FLAG: 'kept',
          },
        })
        expect(offlineAllowlist['HTTPS_PROXY']).toBeUndefined()
        expect(offlineAllowlist['HTTP_PROXY']).toBeUndefined()
        expect(offlineAllowlist['ALL_PROXY']).toBeUndefined()
        expect(offlineAllowlist['FTP_PROXY']).toBeUndefined()
        expect(offlineAllowlist['NO_PROXY']).toBeUndefined()
        expect(offlineAllowlist['https_proxy']).toBeUndefined()
        expect(offlineAllowlist['http_proxy']).toBeUndefined()
        expect(offlineAllowlist['all_proxy']).toBeUndefined()
        expect(offlineAllowlist['SSL_CERT_FILE']).toBeUndefined()
        expect(offlineAllowlist['NODE_EXTRA_CA_CERTS']).toBeUndefined()
        expect(offlineAllowlist['REQUESTS_CA_BUNDLE']).toBeUndefined()
        expect(offlineAllowlist['CURL_CA_BUNDLE']).toBeUndefined()
        expect(offlineAllowlist['requests_ca_bundle']).toBeUndefined()
        expect(offlineAllowlist['curl_ca_bundle']).toBeUndefined()
        expect(offlineAllowlist['SAFE_TOOL_FLAG']).toBe('kept')
      }
    } finally {
      dispose()
      await ctx.fiber.dispose()
    }
  })

  test('Regression: resolves deny paths fast on cyclic Cordis ctx/loader graphs, collapses backup/coordinator mounts, skips runs/, and deduplicates symlinked dshHome', async () => {
    const root = await makeTempDir('sm1a-cyclic-perf-')
    const realHome = join(root, 'real-home')
    const linkHome = join(root, 'link-home')
    const realDsh = join(realHome, '.dsh')
    const rayHome = join(realHome, '.ray')
    const ws = join(realDsh, 'assistant-workspace')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, '.dsh-ray-upgrade-backups', 'snap-1', 'nested'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, 'rsi-coordinators', 'web', 'runs'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, 'assistant-automations', 'runs'), { recursive: true, mode: 0o700 })
    await symlink(realHome, linkHome)

    // Populate upgrade backups, coordinator state, automations DB + 200 run JSON files.
    for (let i = 0; i < 20; i += 1) {
      await writeFile(join(realDsh, '.dsh-ray-upgrade-backups', 'snap-1', `b-${i}.sqlite`), 'bk', { mode: 0o600 })
    }
    await writeFile(join(realDsh, 'rsi-coordinators', 'web', 'automations.sqlite'), 'coord', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-automations', 'state.sqlite'), 'auto', { mode: 0o600 })
    await Promise.all(
      Array.from({ length: 200 }, (_, i) =>
        writeFile(join(realDsh, 'assistant-automations', 'runs', `occ-${i}.json`), '{}', { mode: 0o600 }),
      ),
    )

    // Build a dense cyclic Cordis ctx + loader graph (60 cross-linked entries).
    const signingKey = join(root, 'custom-signing.ed25519.key')
    const svcState = join(root, 'custom-actions-state')
    const entries: Array<Record<string, unknown>> = []
    const services: Record<string, unknown> = {}
    const fakeCtx: Record<string, unknown> = {
      services,
      get(name: string) {
        if (name === 'loader') return fakeLoader
        return services[name]
      },
    }
    fakeCtx['root'] = fakeCtx
    const fakeLoader: Record<string, unknown> = {
      ctx: fakeCtx,
      config: { nested: { root: fakeCtx } },
      entries: () => entries,
    }
    for (let i = 0; i < 60; i += 1) {
      const fiber: Record<string, unknown> = { ctx: fakeCtx }
      fiber['parent'] = fiber
      const entry: Record<string, unknown> = {
        id: `entry-${i}`,
        ctx: fakeCtx,
        parent: fakeLoader,
        children: entries,
        fiber,
        options: {
          name: `plugin-${i}`,
          ...(i === 42 ? { clientSigningKeyPath: signingKey } : {}),
        },
      }
      entries.push(entry)
    }
    services['assistantActions'] = {
      ctx: fakeCtx,
      root: fakeCtx,
      loader: fakeLoader,
      config: { stateRoot: svcState },
    }

    const t0 = performance.now()
    const res = resolveUnifiedDenyPaths({
      rayHome,
      dshHome: realDsh,
      homeDir: linkHome,
      platform: 'linux',
      ctx: fakeCtx as never,
    })
    const resolveMs = performance.now() - t0
    expect(resolveMs).toBeLessThan(1_000)

    // Configured keys extracted despite cyclic graph
    expect(res.summary.extractedKeyPaths).toContain(signingKey)
    expect(res.summary.extractedKeyPaths).toContain(svcState)
    expect(res.denyPaths).toContain(signingKey)
    expect(res.denyPaths).toContain(svcState)

    // Whole-directory masks for upgrade backups & rsi-coordinators (no per-backup-file explosion)
    expect(res.denyPaths).toContain(join(realDsh, '.dsh-ray-upgrade-backups'))
    expect(res.denyPaths).toContain(join(linkHome, '.dsh', '.dsh-ray-upgrade-backups'))
    expect(res.denyPaths).toContain(join(realDsh, 'rsi-coordinators'))
    expect(res.denyPaths).toContain(join(linkHome, '.dsh', 'rsi-coordinators'))
    expect(res.denyPaths.some(p => p.includes('b-0.sqlite'))).toBe(false)

    // Genuine sibling DB in assistant-automations is still masked while runs/ JSONs are skipped
    expect(res.denyPaths).toContain(join(realDsh, 'assistant-automations', 'state.sqlite'))
    expect(res.denyPaths).toContain(join(linkHome, '.dsh', 'assistant-automations', 'state.sqlite'))

    // Verify bwrap argv mounts each collapsed dir ONCE (not 20+ times)
    const wrapped = wrapHostArgvWithOsIsolation({
      argv: ['/bin/true'],
      cwd: ws,
      denyPaths: res.denyPaths,
      options: {
        backend: 'linux-native',
        platform: 'linux',
        verifyExecutable: () => true,
        probeUserns: () => ({ available: true, bwrapPath: '/usr/bin/bwrap', usernsSupported: true }),
        rayHome,
        dshHome: realDsh,
        homeDir: linkHome,
      },
    })
    try {
      const roTargets: string[] = []
      for (let i = 0; i < wrapped.argv.length; i += 1) {
        if (wrapped.argv[i] === '--ro-bind') roTargets.push(wrapped.argv[i + 2]!)
      }
      expect(roTargets.filter(t => t.includes('.dsh-ray-upgrade-backups'))).toEqual([
        join(realDsh, '.dsh-ray-upgrade-backups'),
      ])
      expect(roTargets.filter(t => t.includes('rsi-coordinators'))).toEqual([
        join(realDsh, 'rsi-coordinators'),
      ])
    } finally {
      wrapped.cleanup()
    }
  })

  test('Regression: extracts keys under loader.config.children and service.runtime, masks holdout.seed & sqlite sidecars, handles dangling symlink loops, and coalesces all-masked DB dirs in bwrap', async () => {
    const root = await makeTempDir('sm1a-edge-coalesce-')
    const realHome = join(root, 'real-home')
    const linkHome = join(root, 'link-home')
    const realDsh = join(realHome, '.dsh')
    const rayHome = join(realHome, '.ray')
    const ws = join(realDsh, 'assistant-workspace')
    await mkdir(ws, { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'kernel'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, 'assistant-policy'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, 'assistant-association'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, 'assistant-verifier'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, 'assistant-automations', 'runs'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, '.dsh-ray-upgrade-backups', 'snap-1'), { recursive: true, mode: 0o700 })
    await mkdir(join(realDsh, 'rsi-coordinators', 'web'), { recursive: true, mode: 0o700 })
    await symlink(realHome, linkHome)

    // Populate DB-only dir (should coalesce to 1 dir mount), holdout.seed + sqlite sidecars, mixed dir, and dangling symlink loop.
    await writeFile(join(realDsh, 'assistant-policy', 'policy.sqlite'), 'POL', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-policy', 'policy.sqlite-wal'), 'WAL', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-policy', 'policy.sqlite-shm'), 'SHM', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-association', 'holdout.seed'), 'SEED', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-association', 'state.sqlite'), 'ASSOC', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-verifier', 'verification.sqlite'), 'VER', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-verifier', 'verification.sqlite.creation-reviews'), 'REV', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-automations', 'state.sqlite'), 'AUTO', { mode: 0o600 })
    await writeFile(join(realDsh, 'assistant-automations', 'runs', 'occ-0.json'), '{"ok":true}', { mode: 0o600 })
    await writeFile(join(realDsh, '.dsh-ray-upgrade-backups', 'snap-1', 'secret.sqlite'), 'BK', { mode: 0o600 })
    await writeFile(join(realDsh, 'rsi-coordinators', 'web', 'coord.sqlite'), 'COORD', { mode: 0o600 })
    // Circular symlink inside $DSH_HOME must not hang or throw.
    await symlink(join(realDsh, 'loop-b.sqlite'), join(realDsh, 'loop-a.sqlite'))
    await symlink(join(realDsh, 'loop-a.sqlite'), join(realDsh, 'loop-b.sqlite'))

    // Verify nested loader.config.children and service.runtime key extraction are NOT skipped.
    const childKey = join(root, 'nested-child-signing.key')
    const runtimeState = join(root, 'nested-runtime-state')
    const fakeCtx = {
      get: (name: string) => {
        if (name === 'loader') {
          return {
            config: {
              children: [
                { name: '@dsh-ray/assistant-actions', config: { clientSigningKeyPath: childKey } },
              ],
            },
            entries: () => [],
          }
        }
        if (name === 'assistantIsolation') {
          return { runtime: { stateRoot: runtimeState } }
        }
        return undefined
      },
    }

    const resolveCache = createPathResolveCache()
    const res = resolveUnifiedDenyPaths({
      rayHome,
      dshHome: realDsh,
      homeDir: linkHome,
      platform: 'linux',
      ctx: fakeCtx as never,
      resolveCache,
    })

    expect(res.summary.extractedKeyPaths).toContain(childKey)
    expect(res.summary.extractedKeyPaths).toContain(runtimeState)
    expect(res.denyPaths).toContain(join(realDsh, 'assistant-association', 'holdout.seed'))
    expect(res.denyPaths).toContain(join(realDsh, 'assistant-verifier', 'verification.sqlite.creation-reviews'))

    const wrapped = wrapHostArgvWithOsIsolation({
      argv: ['/bin/true'],
      cwd: ws,
      denyPaths: res.denyPaths,
      resolveCache,
      options: {
        backend: 'linux-native',
        platform: 'linux',
        verifyExecutable: () => true,
        probeUserns: () => ({ available: true, bwrapPath: '/usr/bin/bwrap', usernsSupported: true }),
        rayHome,
        dshHome: realDsh,
        homeDir: linkHome,
      },
    })
    try {
      const roTargets: string[] = []
      for (let i = 0; i < wrapped.argv.length; i += 1) {
        if (wrapped.argv[i] === '--ro-bind') roTargets.push(wrapped.argv[i + 2]!)
      }
      // All-masked DB-only plugin dirs collapse to 1 dir mount each on Linux.
      expect(roTargets.filter(t => t.includes('/assistant-policy'))).toEqual([join(realDsh, 'assistant-policy')])
      expect(roTargets.filter(t => t.includes('/assistant-association'))).toEqual([join(realDsh, 'assistant-association')])
      expect(roTargets.filter(t => t.includes('/assistant-verifier'))).toEqual([join(realDsh, 'assistant-verifier')])
      // Mixed dir (has runs/ subdir) keeps file-level DB mask without collapsing the dir.
      expect(roTargets).toContain(join(realDsh, 'assistant-automations', 'state.sqlite'))
      expect(roTargets).not.toContain(join(realDsh, 'assistant-automations'))
    } finally {
      wrapped.cleanup()
    }

    if (linuxBwrapReady()) {
      const probeScript = [
        'const fs = require("node:fs");',
        'const check = p => { try { return "READ:" + fs.readFileSync(p, "utf8"); } catch (e) { return "ERR:" + e.code; } };',
        `console.log(JSON.stringify({`,
        `  policy: check(${JSON.stringify(join(realDsh, 'assistant-policy', 'policy.sqlite'))}),`,
        `  holdout: check(${JSON.stringify(join(realDsh, 'assistant-association', 'holdout.seed'))}),`,
        `  backup: check(${JSON.stringify(join(realDsh, '.dsh-ray-upgrade-backups', 'snap-1', 'secret.sqlite'))}),`,
        `  coord: check(${JSON.stringify(join(realDsh, 'rsi-coordinators', 'web', 'coord.sqlite'))}),`,
        `  autoDb: check(${JSON.stringify(join(realDsh, 'assistant-automations', 'state.sqlite'))}),`,
        `  autoRun: check(${JSON.stringify(join(realDsh, 'assistant-automations', 'runs', 'occ-0.json'))}),`,
        `}));`,
      ].join('\n')
      const liveWrapped = wrapHostArgvWithOsIsolation({
        argv: [process.execPath, '-e', probeScript],
        cwd: ws,
        denyPaths: res.denyPaths,
        resolveCache,
        options: { backend: 'linux-native', platform: 'linux', rayHome, dshHome: realDsh, homeDir: linkHome },
      })
      try {
        const out = spawnSync(liveWrapped.argv[0]!, liveWrapped.argv.slice(1), {
          cwd: ws,
          env: liveWrapped.env,
          encoding: 'utf8',
        })
        expect(out.status, out.stderr).toBe(0)
        const parsed = JSON.parse(out.stdout.trim()) as Record<string, string>
        expect(parsed['policy']).toMatch(/^ERR:(?:ENOENT|EACCES|EPERM)$/u)
        expect(parsed['holdout']).toMatch(/^ERR:(?:ENOENT|EACCES|EPERM)$/u)
        expect(parsed['backup']).toMatch(/^ERR:(?:ENOENT|EACCES|EPERM)$/u)
        expect(parsed['coord']).toMatch(/^ERR:(?:ENOENT|EACCES|EPERM)$/u)
        expect(parsed['autoDb']).toMatch(/^ERR:(?:ENOENT|EACCES|EPERM)$/u)
        expect(parsed['autoRun']).toBe('READ:{"ok":true}')
      } finally {
        liveWrapped.cleanup()
      }
    }
  })
})
