import { Context, Service, symbols } from '@deepseek-ai/cordis'
import { execFileSync, spawnSync } from 'node:child_process'
import { accessSync, constants, existsSync } from 'node:fs'
import { chmod, mkdir, mkdtemp, realpath, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import {
  buildIsolatedSubprocessPlan,
  clearLinuxBwrapUsernsProbeCacheForTests,
  installRayHostKernelIsolation,
  probeLinuxBwrapUsernsSync,
  resolveHostIsolationScope,
  resolveSandboxCacheDirs,
  resolveUnifiedDenyPaths,
  wrapHostArgvWithOsIsolation,
} from '../src/index.js'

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
})
