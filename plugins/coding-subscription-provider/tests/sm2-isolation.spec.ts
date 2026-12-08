import { mkdirSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { wrapCodingCliWithOsIsolation } from '../src/isolation.ts'

const temporaryRoots: string[] = []

afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('SM2 Coding Subscription TurnIsolationScope OS sandbox enforcement', () => {
  test('drops extraWritablePaths and binds workspace while keeping network under default danger-full-access, and unshares network in restricted modes when TurnIsolationScope is tainted', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-coding-iso-'))
    temporaryRoots.push(root)
    const ws = join(root, 'ws')
    const boundWs = join(root, 'bound-ws')
    const extraDir = join(root, 'extra-writable')
    mkdirSync(ws, { recursive: true })
    mkdirSync(boundWs, { recursive: true })
    mkdirSync(extraDir, { recursive: true })

    const baseEnv = {
      ...process.env,
      SAFE_VAR: 'kept',
      HTTPS_PROXY: 'https://proxy.example:8443',
      HTTP_PROXY: 'http://proxy.example:8080',
      ALL_PROXY: 'socks5://proxy.example:1080',
      https_proxy: 'https://lower.example:8443',
      http_proxy: 'http://lower.example:8080',
      all_proxy: 'socks5://lower.example:1080',
    }

    const untainted = wrapCodingCliWithOsIsolation({
      provider: 'codex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: baseEnv,
      extraWritablePaths: [extraDir],
      sessionId: 'sess-clean',
      turnIsolationScope: { sessionId: 'sess-clean', tainted: false },
    })
    if (process.platform === 'linux' && untainted.command.endsWith('bwrap')) {
      expect(untainted.args).not.toContain('--unshare-net')
      expect(untainted.args).toContain(extraDir)
    }
    expect(untainted.env['HTTPS_PROXY']).toBe('https://proxy.example:8443')
    expect(untainted.env['SAFE_VAR']).toBe('kept')
    untainted.cleanup()

    // Default / danger-full-access tainted turn keeps network and proxy env enabled while shrinking writableRoots
    const taintedDefault = wrapCodingCliWithOsIsolation({
      provider: 'codex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: baseEnv,
      extraWritablePaths: [extraDir],
      sessionId: 'sess-tainted',
      turnIsolationScope: { sessionId: 'sess-tainted', tainted: true, boundWorkspace: boundWs },
    })
    if (process.platform === 'linux' && taintedDefault.command.endsWith('bwrap')) {
      expect(taintedDefault.args).not.toContain('--unshare-net')
      expect(taintedDefault.args).toContain(boundWs)
      expect(taintedDefault.args).not.toContain(extraDir)
    }
    expect(taintedDefault.env['HTTPS_PROXY']).toBe('https://proxy.example:8443')
    expect(taintedDefault.env['HTTP_PROXY']).toBe('http://proxy.example:8080')
    expect(taintedDefault.env['ALL_PROXY']).toBe('socks5://proxy.example:1080')
    expect(taintedDefault.env['SAFE_VAR']).toBe('kept')
    taintedDefault.cleanup()

    const taintedFullAccess = wrapCodingCliWithOsIsolation({
      provider: 'codex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: baseEnv,
      extraWritablePaths: [extraDir],
      sessionId: 'sess-tainted-full',
      turnIsolationScope: { sessionId: 'sess-tainted-full', tainted: true, boundWorkspace: boundWs },
      sandboxMode: 'danger-full-access',
    })
    if (process.platform === 'linux' && taintedFullAccess.command.endsWith('bwrap')) {
      expect(taintedFullAccess.args).not.toContain('--unshare-net')
      expect(taintedFullAccess.args).toContain(boundWs)
      expect(taintedFullAccess.args).not.toContain(extraDir)
    }
    expect(taintedFullAccess.env['HTTPS_PROXY']).toBe('https://proxy.example:8443')
    expect(taintedFullAccess.env['HTTP_PROXY']).toBe('http://proxy.example:8080')
    expect(taintedFullAccess.env['ALL_PROXY']).toBe('socks5://proxy.example:1080')
    taintedFullAccess.cleanup()

    // Explicit restricted sandboxMode ('workspace-write' / 'read-only') or allowNetwork: false enforces --unshare-net AND strips proxy env
    for (const restrictedOpts of [
      { sandboxMode: 'workspace-write' as const },
      { sandboxMode: 'read-only' as const },
      { allowNetwork: false as const },
    ]) {
      const restricted = wrapCodingCliWithOsIsolation({
        provider: 'codex',
        command: process.execPath,
        args: ['--version'],
        cwd: ws,
        env: baseEnv,
        extraWritablePaths: [extraDir],
        sessionId: 'sess-tainted-restricted',
        turnIsolationScope: { sessionId: 'sess-tainted-restricted', tainted: true, boundWorkspace: boundWs },
        ...restrictedOpts,
      })
      if (process.platform === 'linux' && restricted.command.endsWith('bwrap')) {
        expect(restricted.args).toContain('--unshare-net')
        expect(restricted.args).toContain(boundWs)
        expect(restricted.args).not.toContain(extraDir)
      }
      expect(restricted.env['HTTPS_PROXY']).toBeUndefined()
      expect(restricted.env['HTTP_PROXY']).toBeUndefined()
      expect(restricted.env['ALL_PROXY']).toBeUndefined()
      expect(restricted.env['https_proxy']).toBeUndefined()
      expect(restricted.env['http_proxy']).toBeUndefined()
      expect(restricted.env['all_proxy']).toBeUndefined()
      expect(restricted.env['SAFE_VAR']).toBe('kept')
      restricted.cleanup()
    }
  })
})
