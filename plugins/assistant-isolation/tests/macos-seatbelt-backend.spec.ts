import { Context } from '@deepseek-ai/cordis'
import { execFileSync } from 'node:child_process'
import { EventEmitter } from 'node:events'
import { existsSync } from 'node:fs'
import { chmod, link, mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { PassThrough } from 'node:stream'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { SessionId } from '@deepseek-ai/dsh-session'
import { AgentRegistry } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { LlmRuntime } from '@deepseek-ai/dsh-llm'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { SessionStore } from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import {
  AssistantIsolationService,
  buildMacosSeatbeltCommandProfile,
  buildMacosSeatbeltDenyRules,
  buildScrubbedMacosEnv,
  IsolatedVerifierRunner,
  isolationPrincipalDigest,
  resolveSandboxCacheDirs,
  resolveUnifiedDenyPaths,
  runMacosSeatbeltCommand,
  wrapHostArgvWithOsIsolation,
  type MacosSeatbeltAdapter,
} from '../src/index.js'
import { reconcileIsolation, revokeIsolationGrant } from '../src/cli.js'
import { IsolationLedger } from '../src/ledger.js'

const TEST_MAC_UID = process.platform === 'darwin' && (process.getuid?.() ?? 0) > 0 ? process.getuid!() : 501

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

describe('macos-seatbelt generic command profile, env, and adapter execution', () => {
  test('builds deny-default Seatbelt command profiles with explicit network opt-in and writable toggle', () => {
    const offline = buildMacosSeatbeltCommandProfile({
      workspacePath: '/private/tmp/ws-1',
      tmpPath: '/private/tmp/tmp-1',
      readOnlyRoots: ['/opt/homebrew/Cellar/node/24.0.0'],
      workspaceWritable: false,
      allowNetwork: false,
    })
    expect(offline).toContain('(version 1) (deny default)')
    expect(offline).toContain('(allow process-fork)')
    expect(offline).toContain('(allow process-exec')
    expect(offline).toContain('(subpath "/opt/homebrew/Cellar/node/24.0.0")')
    expect(offline).toContain('(allow file-write* (literal "/dev/null") (subpath "/private/tmp/tmp-1"))')
    expect(offline).not.toContain('(subpath "/private/tmp/ws-1")) (allow network')
    expect(offline).not.toContain('(allow network')
    expect(offline).not.toContain('(allow system-socket')

    const writableOnline = buildMacosSeatbeltCommandProfile({
      workspacePath: '/private/tmp/ws-1',
      tmpPath: '/private/tmp/tmp-1',
      writablePaths: ['/private/tmp/extra-w'],
      workspaceWritable: true,
      allowNetwork: true,
    })
    expect(writableOnline).toContain('(subpath "/private/tmp/ws-1")')
    expect(writableOnline).toContain('(subpath "/private/tmp/extra-w")')
    expect(writableOnline).toContain('(allow system-socket) (allow network-outbound)')

    // Rejects relative, empty, traversal, control-character, and overbroad writable paths without hanging
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: 'relative/path', tmpPath: '/private/tmp/tmp-1' })).toThrow(/invalid macOS workspace path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '', tmpPath: '/private/tmp/tmp-1' })).toThrow(/invalid macOS workspace path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '/private/tmp/ws/../etc', tmpPath: '/private/tmp/tmp-1' })).toThrow(/invalid macOS workspace path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '/private/tmp/ws\x01bad', tmpPath: '/private/tmp/tmp-1' })).toThrow(/invalid macOS workspace path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '/private/tmp/ws-1', tmpPath: '/private/tmp/tmp-1', readOnlyRoots: ['relative/ro'] })).toThrow(/invalid macOS readOnlyRoot path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '/private/tmp/ws-1', tmpPath: '/private/tmp/tmp-1', executablePaths: ['/usr/bin/env\n'] })).toThrow(/invalid macOS executable path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '/private/tmp/ws-1', tmpPath: '/private/tmp/tmp-1', writablePaths: ['/Users'] })).toThrow(/overbroad macOS writable path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '/private/tmp/ws-1', tmpPath: '/private/tmp/tmp-1', writablePaths: ['/System/Library'] })).toThrow(/overbroad macOS writable path/i)
    expect(() => buildMacosSeatbeltCommandProfile({ workspacePath: '/private/tmp/ws-1', tmpPath: '/private/tmp/tmp-1', writablePaths: ['/usr'] })).toThrow(/overbroad macOS writable path/i)
  })

  test('scrubs DYLD/LD/NODE_OPTIONS, offline proxies, and locks PATH/HOME/TMPDIR case-insensitively on macOS', () => {
    const offlineEnv = buildScrubbedMacosEnv({
      workspacePath: '/tmp/ws',
      tmpPath: '/tmp/tmp',
      allowNetwork: false,
      env: {
        PATH: '/tmp/attacker/bin',
        path: '/tmp/attacker/lower',
        HOME: '/tmp/attacker-home',
        home: '/tmp/attacker-lower-home',
        TMPDIR: '/tmp/attacker-tmp',
        tmpdir: '/tmp/attacker-lower-tmp',
        DYLD_INSERT_LIBRARIES: '/tmp/evil.dylib',
        dyld_framework_path: '/tmp/evil-fw',
        LD_PRELOAD: '/tmp/evil.so',
        ld_audit: '/tmp/evil-audit.so',
        NODE_OPTIONS: '--require /tmp/evil.js',
        node_options: '--require /tmp/lower.js',
        HTTP_PROXY: 'http://127.0.0.1:8080',
        HTTPS_PROXY: 'https://127.0.0.1:8443',
        SAFE_VAR: 'kept',
      },
    })
    expect(offlineEnv).toEqual({
      PATH: '/usr/bin:/bin',
      LANG: 'C',
      LC_ALL: 'C',
      HOME: '/tmp/ws',
      TMPDIR: '/tmp/tmp',
    })

    const optInEnv = buildScrubbedMacosEnv({
      workspacePath: '/tmp/ws',
      tmpPath: '/tmp/tmp',
      extraAllowedEnvKeys: ['SAFE_VAR'],
      env: {
        SAFE_VAR: 'kept',
        OPENAI_API_KEY: 'sk-secret',
      },
    })
    expect(optInEnv.SAFE_VAR).toBe('kept')
    expect(optInEnv.OPENAI_API_KEY).toBeUndefined()

    const onlineEnv = buildScrubbedMacosEnv({
      workspacePath: '/tmp/ws',
      tmpPath: '/tmp/tmp',
      allowNetwork: true,
      env: { HTTPS_PROXY: 'https://proxy.local:8443', DYLD_LIBRARY_PATH: '/bad' },
    })
    expect(onlineEnv.HTTPS_PROXY).toBe('https://proxy.local:8443')
    expect(onlineEnv.DYLD_LIBRARY_PATH).toBeUndefined()
  })

  test('validates platform/root/permissions/symlinks/readOnlyRoots and enforces PGID SIGKILL + safe artifact export via adapter', async () => {
    const root = await makeTempDir('mac-cmd-')
    const ws = join(root, 'ws')
    const tmp = join(root, 'tmp')
    await mkdir(ws, { mode: 0o700 })
    await mkdir(tmp, { mode: 0o700 })

    // Wrong platform / root uid / missing sandbox-exec
    expect(await runMacosSeatbeltCommand({
      workspacePath: ws, tmpPath: tmp, command: 'echo ok', deadline: Date.now() + 10_000, maxOutputBytes: 4096, signal: new AbortController().signal,
    }, { platform: 'linux', uid: TEST_MAC_UID })).toMatchObject({ status: 'failed', quiescent: true, reason: 'non-root-macos-required' })

    expect(await runMacosSeatbeltCommand({
      workspacePath: ws, tmpPath: tmp, command: 'echo ok', deadline: Date.now() + 10_000, maxOutputBytes: 4096, signal: new AbortController().signal,
    }, { platform: 'darwin', uid: 0 })).toMatchObject({ status: 'failed', quiescent: true, reason: 'non-root-macos-required' })

    expect(await runMacosSeatbeltCommand({
      workspacePath: ws, tmpPath: tmp, command: 'echo ok', deadline: Date.now() + 10_000, maxOutputBytes: 4096, signal: new AbortController().signal,
    }, { platform: 'darwin', uid: TEST_MAC_UID, verifySandboxExec: async () => false })).toMatchObject({ status: 'failed', quiescent: true, reason: 'sandbox-exec-unavailable' })

    // Overbroad read-only root and writablePaths rejected
    expect(await runMacosSeatbeltCommand({
      workspacePath: ws, tmpPath: tmp, command: 'echo ok', readOnlyRoots: ['/Users'], deadline: Date.now() + 10_000, maxOutputBytes: 4096, signal: new AbortController().signal,
    }, { platform: 'darwin', uid: TEST_MAC_UID, verifySandboxExec: async () => true })).toMatchObject({ status: 'failed', quiescent: true, reason: 'overbroad-read-only-root' })

    expect(await runMacosSeatbeltCommand({
      workspacePath: ws, tmpPath: tmp, command: 'echo ok', writablePaths: ['/Users'], deadline: Date.now() + 10_000, maxOutputBytes: 4096, signal: new AbortController().signal,
    }, { platform: 'darwin', uid: TEST_MAC_UID, verifySandboxExec: async () => true })).toMatchObject({ status: 'failed', quiescent: true, reason: 'overbroad-writable-path' })

    expect(await runMacosSeatbeltCommand({
      workspacePath: ws, tmpPath: tmp, command: 'echo ok', writablePaths: ['relative/w'], deadline: Date.now() + 10_000, maxOutputBytes: 4096, signal: new AbortController().signal,
    }, { platform: 'darwin', uid: TEST_MAC_UID, verifySandboxExec: async () => true })).toMatchObject({ status: 'failed', quiescent: true, reason: 'invalid-writable-paths' })

    // Symlink in workspace rejected before spawn
    await symlink('/etc/hosts', join(ws, 'escape'))
    expect(await runMacosSeatbeltCommand({
      workspacePath: ws, tmpPath: tmp, command: 'echo ok', deadline: Date.now() + 10_000, maxOutputBytes: 4096, signal: new AbortController().signal,
    }, { platform: 'darwin', uid: TEST_MAC_UID, verifySandboxExec: async () => true })).toMatchObject({ status: 'failed', quiescent: true, reason: 'invalid-private-workspace' })
    await rm(join(ws, 'escape'))

    // Mocked spawn exercising stdout, PGID SIGKILL on output limit, and artifact collection
    const killedPids: Array<{ pid: number; sig: NodeJS.Signals }> = []
    let activeMockProc: { kill: (sig: NodeJS.Signals) => boolean } | undefined
    const makeSpawn = (mode: 'ok' | 'overflow') => ((_cmd: string, _args: readonly string[]) => {
      const proc = new EventEmitter() as EventEmitter & {
        pid: number
        stdin: PassThrough
        stdout: PassThrough
        stderr: PassThrough
        kill: (sig: NodeJS.Signals) => boolean
        unref: () => void
      }
      proc.pid = 42424
      proc.stdin = new PassThrough()
      proc.stdout = new PassThrough()
      proc.stderr = new PassThrough()
      proc.kill = (sig: NodeJS.Signals) => { proc.emit('close', null, sig); return true }
      proc.unref = () => {}
      activeMockProc = proc
      queueMicrotask(() => {
        if (mode === 'ok') {
          proc.stdout.end('hello-mac\n')
          proc.stderr.end('')
          proc.emit('close', 0, null)
        } else {
          proc.stdout.write('x'.repeat(100))
        }
      })
      return proc as never
    }) as never

    await writeFile(join(ws, 'out.txt'), 'artifact-body', { mode: 0o600 })
    const okResult = await runMacosSeatbeltCommand({
      workspacePath: ws,
      tmpPath: tmp,
      command: 'echo hello-mac',
      artifacts: ['out.txt'],
      workspaceWritable: true,
      deadline: Date.now() + 10_000,
      maxOutputBytes: 4096,
      maxArtifactBytes: 1024,
      signal: new AbortController().signal,
    }, {
      platform: 'darwin',
      uid: TEST_MAC_UID,
      verifySandboxExec: async () => true,
      spawn: makeSpawn('ok'),
    })
    expect(okResult).toMatchObject({
      status: 'succeeded',
      quiescent: true,
      exitCode: 0,
      stdout: 'hello-mac\n',
      artifacts: [{ path: 'out.txt', content: 'artifact-body' }],
    })

    // Hardlinked artifact rejected
    await writeFile(join(root, 'outside.txt'), 'outside', { mode: 0o600 })
    await link(join(root, 'outside.txt'), join(ws, 'hardlink.txt'))
    const badArtifact = await runMacosSeatbeltCommand({
      workspacePath: ws,
      tmpPath: tmp,
      command: 'echo ok',
      artifacts: ['hardlink.txt'],
      deadline: Date.now() + 10_000,
      maxOutputBytes: 4096,
      signal: new AbortController().signal,
    }, {
      platform: 'darwin',
      uid: TEST_MAC_UID,
      verifySandboxExec: async () => true,
      spawn: makeSpawn('ok'),
    })
    expect(badArtifact).toMatchObject({ status: 'failed', quiescent: true, artifacts: [] })
    await rm(join(ws, 'hardlink.txt'))

    // Output overflow triggers PGID SIGKILL
    const overflow = await runMacosSeatbeltCommand({
      workspacePath: ws,
      tmpPath: tmp,
      command: 'yes',
      deadline: Date.now() + 10_000,
      maxOutputBytes: 16,
      signal: new AbortController().signal,
    }, {
      platform: 'darwin',
      uid: TEST_MAC_UID,
      verifySandboxExec: async () => true,
      spawn: makeSpawn('overflow'),
      killProcessGroup: (pid, sig) => {
        killedPids.push({ pid, sig })
        activeMockProc?.kill(sig)
      },
    })
    expect(overflow).toMatchObject({ status: 'output-limit', quiescent: true })
    expect(killedPids).toContainEqual({ pid: 42424, sig: 'SIGKILL' })
  })

  test('IsolatedVerifierRunner supports macos-seatbelt (and auto) with durable receipts, idempotency, and finite budget', async () => {
    const stateRoot = await makeTempDir('mac-verifier-')
    let calls = 0
    const adapter: MacosSeatbeltAdapter = {
      platform: 'darwin',
      uid: TEST_MAC_UID,
      verifySandboxExec: async () => true,
      runCommand: async (input, policy) => {
        calls += 1
        expect(policy).toContain('(deny default)')
        expect(policy).not.toContain('(allow network')
        const artifact = await readFile(join(input.workspacePath, 'artifact'), 'utf8')
        return {
          status: 'succeeded',
          quiescent: true,
          exitCode: 0,
          stdout: `verified:${artifact}:${input.stdin}`,
          stderr: '',
          artifacts: [],
        }
      },
    }

    const runner = new IsolatedVerifierRunner({
      backend: 'auto',
      stateRoot,
      authorityDigest: 'a'.repeat(64),
      command: '/bin/sh -c "cat artifact"',
      expiresAt: Date.now() + 60_000,
      maxRuns: 1,
      maxTotalDurationMs: 10_000,
      maxDurationMs: 5_000,
      maxOutputBytes: 4096,
      adapter,
    }, { platform: 'darwin', uid: TEST_MAC_UID, allowHostPaths: true })

    try {
      const first = await runner.run('key-1', 'payload', 'stdin-val', new AbortController().signal)
      expect(first).toMatchObject({ status: 'succeeded', quiescent: true, stdout: 'verified:payload:stdin-val' })
      expect(calls).toBe(1)

      // Exact replay returns persisted result without re-running
      expect(await runner.run('key-1', 'payload', 'stdin-val', new AbortController().signal)).toEqual(first)
      expect(calls).toBe(1)

      // Different request under same key fails conflict
      await expect(runner.run('key-1', 'changed', 'stdin-val', new AbortController().signal)).rejects.toThrow(/different request/i)

      // Budget exhausted after 1 run
      await expect(runner.run('key-2', 'payload', 'stdin-val', new AbortController().signal)).rejects.toThrow(/budget exhausted/i)
    } finally {
      await runner.close()
    }
  })

  test('AssistantIsolationService runs macos-seatbelt jobs, enforces receipts, and supports CLI reconcile/revoke', async () => {
    const root = await makeTempDir('mac-service-')
    const stateRoot = join(root, 'state')
    const project = join(root, 'project')
    await mkdir(stateRoot, { mode: 0o700 })
    await mkdir(project, { mode: 0o700 })

    const ctx = new Context()
    await ctx.plugin(LlmRuntime)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionStore)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt, { includeHarnessIdentity: false, includeRuntimeContext: true, personaPrefix: '' })
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AgentRegistry)
    await ctx.plugin(AgentLoop, { agents: [] })

    ctx.provide('assistantDelivery' as never, {
      preferencePrincipalForAgent: (agent: Agent) => ({
        principalId: 'owner',
        principalLineage: { principalRecordId: 'record-owner', principalVersion: 1 },
        scope: { workspace: project, preset: 'primary' },
        sessionId: String(agent.session.id),
      }),
    } as never)

    new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'deny',
      rules: [
        { id: 'run', effect: 'allow', actions: ['execute'], resource: { kind: 'tool', id: 'isolation_run' } },
        { id: 'discover', effect: 'allow', actions: ['execute'], resource: { kind: 'tool', id: 'isolation_grants' } },
        { id: 'grant', effect: 'allow', actions: ['execute'], resource: { kind: 'tool', id: 'isolation:mac-offline' } },
      ],
    })

    const macosAdapter: MacosSeatbeltAdapter = {
      platform: 'darwin',
      uid: TEST_MAC_UID,
      verifySandboxExec: async () => true,
      runCommand: async input => {
        const infile = await readFile(join(input.workspacePath, 'input.txt'), 'utf8')
        await writeFile(join(input.workspacePath, 'out.txt'), `mac:${infile}`, { mode: 0o600 })
        return {
          status: 'succeeded',
          quiescent: true,
          exitCode: 0,
          stdout: 'mac-stdout\n',
          stderr: '',
          artifacts: [],
        }
      },
    }

    const service = new AssistantIsolationService(ctx, {
      backend: 'macos-seatbelt',
      stateRoot,
      limits: { maxDurationMs: 5000, maxOutputBytes: 4096 },
      grants: [{
        id: 'mac-offline',
        revision: 1,
        principalDigest: isolationPrincipalDigest('owner'),
        principalRecordId: 'record-owner',
        principalVersion: 1,
        workspace: project,
        agentPreset: 'primary',
        expiresAt: Date.now() + 60_000,
        maxRuns: 3,
        maxTotalDurationMs: 30_000,
      }],
    }, { platform: 'darwin', uid: TEST_MAC_UID, allowHostPaths: true, macosAdapter })

    const agentHandle = await ctx.agents.create({ sessionId: SessionId('mac-sess'), meta: { cwd: project, agentPreset: 'primary' } })
    try {
      await service.ready
      const grants = await service.discover(agentHandle.agent)
      expect(grants).toHaveLength(1)
      expect(grants[0]?.id).toBe('mac-offline')

      const res = await service.run(agentHandle.agent, {
        grantId: 'mac-offline',
        idempotencyKey: 'mac-job-1',
        command: 'cat input.txt > out.txt',
        files: [{ path: 'input.txt', content: 'hello' }],
        artifacts: ['out.txt'],
      }, new AbortController().signal)

      expect(res).toMatchObject({
        status: 'succeeded',
        quiescent: true,
        exitCode: 0,
        stdout: 'mac-stdout\n',
        artifacts: [{ path: 'out.txt', content: 'mac:hello' }],
      })

      const db = new DatabaseSync(join(stateRoot, 'ledger.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT backend_kind, status FROM isolation_jobs').get()).toEqual({
          backend_kind: 'macos-seatbelt',
          status: 'succeeded',
        })
      } finally {
        db.close()
      }
    } finally {
      await agentHandle.dispose()
      await ctx.fiber.dispose()
    }

    // Seed an unresolved pre-dispatch macos-seatbelt job and reconcile via CLI
    const ledger = new IsolationLedger(join(stateRoot, 'ledger.sqlite'))
    const auth = ledger.claimController('cli-test', 30_000)
    const prepared = ledger.prepare({
      identity: {
        principalDigest: isolationPrincipalDigest('owner'),
        principalRecordId: 'record-owner',
        principalVersion: 1,
        workspace: project,
        agentPreset: 'primary',
      },
      sessionId: 'mac-sess',
      grantId: 'mac-offline',
      idempotencyKey: 'mac-job-pending',
      requestDigest: 'd'.repeat(64),
      durationMs: 1000,
      backend: 'macos-seatbelt',
      authority: auth,
    }).job
    ledger.releaseController(auth)
    ledger.close()

    expect(await reconcileIsolation(stateRoot)).toEqual({ checked: 1, released: 1, retained: 0 })
    const checkLedger = new IsolationLedger(join(stateRoot, 'ledger.sqlite'))
    try {
      expect(checkLedger.get(prepared.id)?.result).toMatchObject({ status: 'unknown', quiescent: true })
      const auth2 = checkLedger.claimController('cli-revoke', 30_000)
      checkLedger.prepare({
        identity: {
          principalDigest: isolationPrincipalDigest('owner'),
          principalRecordId: 'record-owner',
          principalVersion: 1,
          workspace: project,
          agentPreset: 'primary',
        },
        sessionId: 'mac-sess',
        grantId: 'mac-offline',
        idempotencyKey: 'mac-job-revoke',
        requestDigest: 'e'.repeat(64),
        durationMs: 1000,
        backend: 'macos-seatbelt',
        authority: auth2,
      })
      checkLedger.releaseController(auth2)
    } finally {
      checkLedger.close()
    }
    expect(await revokeIsolationGrant(stateRoot, 'mac-offline', 1)).toMatchObject({
      revoked: true,
      nativeResourcesQuiescent: true,
      nativeRetained: 0,
    })
  })
})

describe.skipIf(process.platform !== 'darwin')('real macOS sandbox-exec command execution', () => {
  test('executes shell command, exports artifact, blocks network, and cancels cleanly', async () => {
    const root = await makeTempDir('real-mac-cmd-')
    const ws = join(root, 'ws')
    const tmp = join(root, 'tmp')
    await mkdir(ws, { mode: 0o700 })
    await mkdir(tmp, { mode: 0o700 })

    const res = await runMacosSeatbeltCommand({
      workspacePath: ws,
      tmpPath: tmp,
      command: 'printf "real-mac" > out.txt && printf "ok"',
      artifacts: ['out.txt'],
      workspaceWritable: true,
      allowNetwork: false,
      deadline: Date.now() + 10_000,
      maxOutputBytes: 4096,
      signal: new AbortController().signal,
    })
    expect(res).toMatchObject({
      status: 'succeeded',
      quiescent: true,
      exitCode: 0,
      stdout: 'ok',
      artifacts: [{ path: 'out.txt', content: 'real-mac' }],
    })
  })

  test('FH1 live sandbox-exec enforces outside-writable EPERM, unified deny mask RW EPERM (incl. symlinks & -wal), env scrubbing, sandbox caches, tainted network denial, and empty denyPaths fail-closed', async () => {
    const root = await makeTempDir('real-mac-fh1-')
    const homeDir = join(root, 'home')
    const rayHome = join(root, 'ray-home')
    const dshHome = join(root, 'dsh-home')
    const ws1 = join(root, 'ws1')
    const ws2 = join(root, 'ws2')
    const outsideDir = join(root, 'outside-ro')
    const secretTargetDir = join(root, 'secret-target')
    const symAlias = join(ws1, 'secret-link')

    await mkdir(join(homeDir, '.ssh'), { recursive: true, mode: 0o700 })
    await mkdir(join(homeDir, '.codex'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'self'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'plugins', 'sources'), { recursive: true, mode: 0o700 })
    await mkdir(join(rayHome, 'state', 'assistant-policy'), { recursive: true, mode: 0o700 })
    await mkdir(join(dshHome, 'credentials-keychain'), { recursive: true, mode: 0o700 })
    await mkdir(ws1, { recursive: true, mode: 0o700 })
    await mkdir(ws2, { recursive: true, mode: 0o700 })
    await mkdir(outsideDir, { recursive: true, mode: 0o700 })
    await mkdir(secretTargetDir, { recursive: true, mode: 0o700 })

    await writeFile(join(dshHome, '.credentials.yaml'), 'api_key: SECRET', { mode: 0o600 })
    await writeFile(join(dshHome, 'credentials-keychain', 'a.secret'), 'KEYCHAIN_SECRET', { mode: 0o600 })
    await writeFile(join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'), 'POLICY_DB', { mode: 0o600 })
    await writeFile(join(rayHome, 'state', 'assistant-policy', 'policy.sqlite-wal'), 'POLICY_WAL', { mode: 0o600 })
    await writeFile(join(rayHome, 'self', 'autobiography.jsonl'), '{"bio":"secret"}', { mode: 0o600 })
    await writeFile(join(homeDir, '.ssh', 'id_ed25519'), 'SSH_KEY', { mode: 0o600 })
    await writeFile(join(homeDir, '.codex', 'auth.json'), '{"token":"CODEX"}', { mode: 0o600 })
    await writeFile(join(secretTargetDir, 'token.txt'), 'SYM_SECRET', { mode: 0o600 })
    await symlink(secretTargetDir, symAlias)

    const denyResult = resolveUnifiedDenyPaths({
      rayHome,
      dshHome,
      homeDir,
      platform: 'darwin',
      extraDenyPaths: [symAlias],
    })
    const cacheDirs = resolveSandboxCacheDirs(rayHome, 'darwin')

    const script = [
      'const fs = require("node:fs");',
      'const out = {};',
      `fs.writeFileSync(${JSON.stringify(join(ws1, 'ok.txt'))}, "w1"); out.ws1Write = true;`,
      `fs.writeFileSync(${JSON.stringify(join(rayHome, 'plugins', 'sources', 'p.js'))}, "ok"); out.sourcesWrite = true;`,
      `try { fs.writeFileSync(${JSON.stringify(join(outsideDir, 'escape.txt'))}, "bad"); out.outsideWrite = true; } catch (e) { out.outsideErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(dshHome, '.credentials.yaml'))}, "utf8"); out.credRead = true; } catch (e) { out.credReadErr = e.code; }`,
      `try { fs.writeFileSync(${JSON.stringify(join(dshHome, '.credentials.yaml'))}, "x"); out.credWrite = true; } catch (e) { out.credWriteErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(dshHome, 'credentials-keychain', 'a.secret'))}, "utf8"); out.kcRead = true; } catch (e) { out.kcErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'))}, "utf8"); out.polRead = true; } catch (e) { out.polErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(rayHome, 'state', 'assistant-policy', 'policy.sqlite-wal'))}, "utf8"); out.walRead = true; } catch (e) { out.walErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(rayHome, 'self', 'autobiography.jsonl'))}, "utf8"); out.bioRead = true; } catch (e) { out.bioErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(homeDir, '.ssh', 'id_ed25519'))}, "utf8"); out.sshRead = true; } catch (e) { out.sshErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(homeDir, '.codex', 'auth.json'))}, "utf8"); out.codexRead = true; } catch (e) { out.codexErr = e.code; }`,
      `try { fs.readFileSync(${JSON.stringify(join(symAlias, 'token.txt'))}, "utf8"); out.symRead = true; } catch (e) { out.symErr = e.code; }`,
      `try { fs.writeFileSync(${JSON.stringify(join(secretTargetDir, 'token.txt'))}, "x"); out.symWrite = true; } catch (e) { out.symWriteErr = e.code; }`,
      'out.env = { OPENAI_API_KEY: process.env.OPENAI_API_KEY ?? null, DEEPSEEK_API_KEY: process.env.DEEPSEEK_API_KEY ?? null, GITHUB_TOKEN: process.env.GITHUB_TOKEN ?? null, NODE_OPTIONS: process.env.NODE_OPTIONS ?? null, npmCache: process.env.npm_config_cache, pnpmStore: process.env.pnpm_config_store_dir, pipCache: process.env.PIP_CACHE_DIR, xdgCache: process.env.XDG_CACHE_HOME };',
      'console.log(JSON.stringify(out));',
    ].join(' ')

    const wrapped = wrapHostArgvWithOsIsolation({
      argv: [process.execPath, '-e', script],
      cwd: ws1,
      denyPaths: denyResult.denyPaths,
      writableRoots: [ws1, join(rayHome, 'plugins', 'sources'), cacheDirs.cacheRoot, cacheDirs.tmpDir],
      sandboxCacheDirs: cacheDirs,
      allowNetwork: true,
      env: {
        PATH: process.env.PATH ?? '/usr/bin:/bin',
        OPENAI_API_KEY: 'sk-mac-leak',
        DEEPSEEK_API_KEY: 'sk-ds-leak',
        GITHUB_TOKEN: 'ghp-mac-leak',
        NODE_OPTIONS: '--require /tmp/evil.js',
      },
      options: { backend: 'macos-seatbelt', platform: 'darwin', dshHome, homeDir, rayHome },
    })

    let stdout = ''
    try {
      stdout = execFileSync(wrapped.argv[0]!, wrapped.argv.slice(1), {
        cwd: ws1,
        env: wrapped.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
    } finally {
      wrapped.cleanup()
    }
    const parsed = JSON.parse(stdout) as Record<string, unknown>
    expect(parsed['ws1Write']).toBe(true)
    expect(parsed['sourcesWrite']).toBe(true)
    expect(parsed['outsideWrite']).toBeUndefined()
    expect(parsed['outsideErr']).toBe('EPERM')
    for (const key of ['credRead', 'credWrite', 'kcRead', 'polRead', 'walRead', 'bioRead', 'sshRead', 'codexRead', 'symRead', 'symWrite']) {
      expect(parsed[key], `expected ${key} blocked`).toBeUndefined()
    }
    for (const errKey of ['credReadErr', 'credWriteErr', 'kcErr', 'polErr', 'walErr', 'bioErr', 'sshErr', 'codexErr', 'symErr', 'symWriteErr']) {
      expect(['EPERM', 'EACCES']).toContain(parsed[errKey])
    }
    expect(parsed['env']).toEqual({
      OPENAI_API_KEY: null,
      DEEPSEEK_API_KEY: null,
      GITHUB_TOKEN: null,
      NODE_OPTIONS: null,
      npmCache: cacheDirs.npmCache,
      pnpmStore: cacheDirs.pnpmStore,
      pipCache: cacheDirs.pipCache,
      xdgCache: cacheDirs.xdgCache,
    })
    expect(existsSync(join(outsideDir, 'escape.txt'))).toBe(false)

    // Tainted turn: denies outbound network AND shrinks writable roots to ws1 (ws2 write fails EPERM).
    const taintedScript = [
      'const fs = require("node:fs");',
      'const net = require("node:net");',
      'const out = {};',
      `try { fs.writeFileSync(${JSON.stringify(join(ws2, 'pwn.txt'))}, "x"); out.ws2Write = true; } catch (e) { out.ws2Err = e.code; }`,
      'const s = net.connect({ host: "127.0.0.1", port: 9 });',
      's.on("error", e => { out.netErr = e.code; console.log(JSON.stringify(out)); });',
      's.on("connect", () => { out.netConnected = true; s.destroy(); console.log(JSON.stringify(out)); });',
    ].join(' ')
    const taintedWrapped = wrapHostArgvWithOsIsolation({
      argv: [process.execPath, '-e', taintedScript],
      cwd: ws1,
      denyPaths: denyResult.denyPaths,
      writableRoots: [ws1, cacheDirs.cacheRoot, cacheDirs.tmpDir],
      sandboxCacheDirs: cacheDirs,
      allowNetwork: false,
      options: { backend: 'macos-seatbelt', platform: 'darwin', dshHome, homeDir, rayHome },
    })
    let taintedOut = ''
    try {
      taintedOut = execFileSync(taintedWrapped.argv[0]!, taintedWrapped.argv.slice(1), {
        cwd: ws1,
        env: taintedWrapped.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
    } finally {
      taintedWrapped.cleanup()
    }
    const taintedParsed = JSON.parse(taintedOut) as Record<string, unknown>
    expect(taintedParsed['ws2Write']).toBeUndefined()
    expect(taintedParsed['ws2Err']).toBe('EPERM')
    expect(taintedParsed['netConnected']).toBeUndefined()
    expect(['EPERM', 'EACCES', 'ECONNREFUSED']).toContain(taintedParsed['netErr'])

    // Loopback TCP bind (used by local ACP language servers such as `agy acp`) is allowed
    // when allowNetwork=true and denied with EPERM when allowNetwork=false (tainted turns).
    const loopbackBindScript = [
      'const net = require("node:net");',
      'const srv = net.createServer();',
      'srv.once("error", e => { console.log(JSON.stringify({ ok: false, code: e.code })); process.exit(0); });',
      'srv.listen(0, "127.0.0.1", () => { const addr = srv.address(); srv.close(() => { console.log(JSON.stringify({ ok: true, port: addr.port })); }); });',
    ].join(' ')
    const onlineBind = wrapHostArgvWithOsIsolation({
      argv: [process.execPath, '-e', loopbackBindScript],
      cwd: ws1,
      denyPaths: denyResult.denyPaths,
      writableRoots: [ws1, cacheDirs.cacheRoot, cacheDirs.tmpDir],
      sandboxCacheDirs: cacheDirs,
      allowNetwork: true,
      options: { backend: 'macos-seatbelt', platform: 'darwin', dshHome, homeDir, rayHome },
    })
    let onlineBindOut = ''
    try {
      onlineBindOut = execFileSync(onlineBind.argv[0]!, onlineBind.argv.slice(1), {
        cwd: ws1,
        env: onlineBind.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
    } finally {
      onlineBind.cleanup()
    }
    expect(JSON.parse(onlineBindOut)).toMatchObject({ ok: true })

    const offlineBind = wrapHostArgvWithOsIsolation({
      argv: [process.execPath, '-e', loopbackBindScript],
      cwd: ws1,
      denyPaths: denyResult.denyPaths,
      writableRoots: [ws1, cacheDirs.cacheRoot, cacheDirs.tmpDir],
      sandboxCacheDirs: cacheDirs,
      allowNetwork: false,
      options: { backend: 'macos-seatbelt', platform: 'darwin', dshHome, homeDir, rayHome },
    })
    let offlineBindOut = ''
    try {
      offlineBindOut = execFileSync(offlineBind.argv[0]!, offlineBind.argv.slice(1), {
        cwd: ws1,
        env: offlineBind.env,
        encoding: 'utf8',
        timeout: 15_000,
      })
    } finally {
      offlineBind.cleanup()
    }
    expect(JSON.parse(offlineBindOut)).toMatchObject({ ok: false, code: 'EPERM' })

    // Empty denyPaths fails closed without spawning sandbox-exec.
    expect(() => wrapHostArgvWithOsIsolation({
      argv: [process.execPath, '-e', 'console.log("ok")'],
      cwd: ws1,
      denyPaths: [],
      options: { backend: 'macos-seatbelt', platform: 'darwin', dshHome, homeDir, rayHome },
    })).toThrow(/non-empty.*denyPaths/iu)
  })
})

describe('macOS Seatbelt denyPaths & host access rules', () => {
  test('emits explicit deny rules after allow rules and rejects conflicts with workspace', async () => {
    const deny = buildMacosSeatbeltDenyRules(['/Users/ray/.ray/kernel', '/Users/ray/.ray/energy/energy.sqlite'])
    expect(deny).toContain('(deny file-read* file-write*')
    expect(deny).toContain('(subpath "/Users/ray/.ray/kernel")')
    expect(deny).toContain('(literal "/Users/ray/.ray/energy/energy.sqlite-wal")')

    const hostProfile = buildMacosSeatbeltCommandProfile({
      workspacePath: '/Users/ray/work',
      tmpPath: '/Users/ray/work',
      allowDefaultHostAccess: true,
      denyPaths: ['/Users/ray/.ray/kernel', '/Users/ray/.ray/credentials'],
    })
    expect(hostProfile).toMatch(/^\(version 1\) \(allow default\) \(deny file-read\* file-write\*/u)
    expect(hostProfile).toContain('"/Users/ray/.ray/credentials"')

    const root = await makeTempDir('mac-deny-conflict-')
    const ws = join(root, 'kernel')
    await mkdir(ws, { mode: 0o700 })
    const res = await runMacosSeatbeltCommand({
      workspacePath: ws,
      tmpPath: ws,
      command: 'echo blocked',
      denyPaths: [ws],
      deadline: Date.now() + 10_000,
      maxOutputBytes: 4096,
      signal: new AbortController().signal,
    }, { platform: 'darwin', uid: TEST_MAC_UID, verifySandboxExec: async () => true })
    expect(res).toMatchObject({ status: 'failed', reason: 'denied-path-conflict' })
  })

  test('SM1a hostCommandProfile enforces strict writable-roots without allow default, expands /private firmlinks, and masks symlink targets', async () => {
    const root = await makeTempDir('mac-host-cmd-')
    const targetDir = join(root, 'secret-target')
    const linkPath = join(root, 'secret-link')
    await mkdir(targetDir, { mode: 0o700 })
    await writeFile(join(targetDir, 'key.pem'), 'PRIVATE', { mode: 0o600 })
    await symlink(targetDir, linkPath)

    const profile = buildMacosSeatbeltCommandProfile({
      workspacePath: '/var/tmp/mac-ws',
      tmpPath: '/tmp/mac-tmp',
      writablePaths: ['/var/tmp/mac-ws', '/tmp/mac-tmp'],
      denyPaths: [linkPath, '/Users/ray/.ssh'],
      allowDefaultHostAccess: false,
      hostCommandProfile: true,
      allowNetwork: true,
    })
    expect(profile).toMatch(/^\(version 1\) \(deny default\)/u)
    expect(profile).toContain('(allow file-read* (subpath "/"))')
    expect(profile).toContain('(allow process-exec)')
    expect(profile).toContain('(allow network-outbound)')
    expect(profile).toContain('(allow network-bind (local ip "localhost:*"))')
    expect(profile).toContain('(allow network-inbound (local ip "localhost:*"))')
    // Must allow /private/var and /private/tmp firmlink equivalents of writablePaths
    expect(profile).toContain('(subpath "/private/var/tmp/mac-ws")')
    expect(profile).toContain('(subpath "/private/tmp/mac-tmp")')
    // Must deny BOTH symlink path and its resolved target
    expect(profile).toContain(`(subpath "${linkPath}")`)
    expect(profile).toContain(`(subpath "${targetDir}")`)
    expect(profile).toContain('(subpath "/Users/ray/.ssh")')
  })

  test('rejects /private/tmp, /private/var, /private/etc as overbroad macOS writable roots and blocks tainted/rayHome cwd bypass', async () => {
    const root = await makeTempDir('mac-overbroad-')
    const wsReal = join(root, 'ws')
    const tmpReal = join(root, 'tmp')
    await mkdir(wsReal, { mode: 0o700 })
    await mkdir(tmpReal, { mode: 0o700 })

    for (const overbroad of ['/private/tmp', '/private/var', '/private/etc']) {
      expect(() => buildMacosSeatbeltCommandProfile({
        workspacePath: '/private/tmp/ws-1',
        tmpPath: '/private/tmp/tmp-1',
        writablePaths: [overbroad],
        hostCommandProfile: true,
      })).toThrow(/overbroad macOS writable path/i)

      const res = await runMacosSeatbeltCommand({
        workspacePath: wsReal,
        tmpPath: tmpReal,
        command: 'echo ok',
        writablePaths: [overbroad],
        deadline: Date.now() + 10_000,
        maxOutputBytes: 4096,
        signal: new AbortController().signal,
      }, { platform: 'darwin', uid: TEST_MAC_UID, verifySandboxExec: async () => true })
      expect(res).toMatchObject({ status: 'failed', reason: 'overbroad-writable-path' })
    }

    const ws1 = '/private/tmp/mac-ws1'
    const ws2 = '/private/tmp/mac-ws2'
    const rayHome = '/Users/ray/.ray'
    const dshHome = '/Users/ray/.dsh'
    const taintedWrapped = wrapHostArgvWithOsIsolation({
      argv: ['/bin/sh', '-c', 'pwd'],
      cwd: ws2,
      writableRoots: [ws1],
      denyPaths: [`${rayHome}/kernel`, `${dshHome}/.credentials.yaml`],
      allowNetwork: false,
      options: {
        backend: 'macos-seatbelt',
        platform: 'darwin',
        verifyExecutable: () => true,
        homeDir: '/Users/ray',
        dshHome,
        rayHome,
      },
    })
    const taintedProfile = taintedWrapped.argv[2]!
    expect(taintedProfile).toContain(`(subpath ${JSON.stringify(ws1)})`)
    expect(taintedProfile).not.toContain(`(subpath ${JSON.stringify(ws2)})`)
    expect(taintedProfile).not.toContain('(allow network-outbound)')
    expect(taintedProfile).not.toContain('(allow network-bind')
    expect(taintedProfile).not.toContain('(allow network-inbound')

    const rayMemCwdWrapped = wrapHostArgvWithOsIsolation({
      argv: ['/bin/sh', '-c', 'pwd'],
      cwd: `${rayHome}/state/personal-memory`,
      denyPaths: [`${rayHome}/kernel`, `${dshHome}/.credentials.yaml`],
      options: {
        backend: 'macos-seatbelt',
        platform: 'darwin',
        verifyExecutable: () => true,
        homeDir: '/Users/ray',
        dshHome,
        rayHome,
      },
    })
    const rayMemProfile = rayMemCwdWrapped.argv[2]!
    expect(rayMemProfile).not.toContain(`(subpath ${JSON.stringify(`${rayHome}/state/personal-memory`)})`)
    expect(rayMemProfile).not.toContain(`(subpath ${JSON.stringify(rayHome)})`)

    expect(() => buildMacosSeatbeltCommandProfile({
      workspacePath: '/private/tmp/mac-ws',
      tmpPath: '/private/tmp/mac-tmp',
      denyPaths: [],
      requireDenyPaths: true,
    })).toThrow(/non-empty denyPaths required/iu)

    let macSpawnCalled = false
    const macEmptyDeny = await runMacosSeatbeltCommand({
      workspacePath: wsReal,
      tmpPath: tmpReal,
      command: 'echo blocked',
      denyPaths: [],
      requireDenyPaths: true,
      deadline: Date.now() + 10_000,
      maxOutputBytes: 4096,
      signal: new AbortController().signal,
    }, {
      platform: 'darwin',
      uid: TEST_MAC_UID,
      verifySandboxExec: async () => true,
      spawn: (() => {
        macSpawnCalled = true
        throw new Error('must not spawn with empty denyPaths')
      }) as never,
    })
    expect(macSpawnCalled).toBe(false)
    expect(macEmptyDeny).toMatchObject({ status: 'failed', quiescent: true, reason: 'empty-deny-paths' })
  })
})
