import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { wrapTraexWithOsIsolation } from '../src/isolation.ts'

const temporaryRoots: string[] = []

afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('SM2 TraeX ACP TurnIsolationScope OS sandbox enforcement', () => {
  test('confines workspace root while keeping network under default danger-full-access, and enforces --unshare-net in restricted modes when TurnIsolationScope is tainted', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-traex-iso-'))
    temporaryRoots.push(root)
    const ws = join(root, 'ws')
    const boundWs = join(root, 'bound-ws')
    const { mkdirSync } = await import('node:fs')
    mkdirSync(ws, { recursive: true })
    mkdirSync(boundWs, { recursive: true })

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

    const untainted = wrapTraexWithOsIsolation({
      backend: 'traex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: baseEnv,
      sessionId: 'sess-clean',
      turnIsolationScope: { sessionId: 'sess-clean', tainted: false },
    })
    if (process.platform === 'linux' && untainted.command.endsWith('bwrap')) {
      expect(untainted.args).not.toContain('--unshare-net')
    }
    expect(untainted.env['HTTPS_PROXY']).toBe('https://proxy.example:8443')
    expect(untainted.env['SAFE_VAR']).toBe('kept')
    untainted.cleanup()

    // Default / danger-full-access tainted turn keeps network and proxy env enabled while binding boundWorkspace
    const taintedDefault = wrapTraexWithOsIsolation({
      backend: 'traex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: baseEnv,
      sessionId: 'sess-tainted',
      turnIsolationScope: { sessionId: 'sess-tainted', tainted: true, boundWorkspace: boundWs },
    })
    if (process.platform === 'linux' && taintedDefault.command.endsWith('bwrap')) {
      expect(taintedDefault.args).not.toContain('--unshare-net')
      expect(taintedDefault.args).toContain(boundWs)
    }
    expect(taintedDefault.env['HTTPS_PROXY']).toBe('https://proxy.example:8443')
    expect(taintedDefault.env['HTTP_PROXY']).toBe('http://proxy.example:8080')
    expect(taintedDefault.env['ALL_PROXY']).toBe('socks5://proxy.example:1080')
    expect(taintedDefault.env['SAFE_VAR']).toBe('kept')
    taintedDefault.cleanup()

    const taintedFullAccess = wrapTraexWithOsIsolation({
      backend: 'traex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: baseEnv,
      sessionId: 'sess-tainted-full',
      turnIsolationScope: { sessionId: 'sess-tainted-full', tainted: true, boundWorkspace: boundWs },
      sandboxMode: 'danger-full-access',
    })
    if (process.platform === 'linux' && taintedFullAccess.command.endsWith('bwrap')) {
      expect(taintedFullAccess.args).not.toContain('--unshare-net')
      expect(taintedFullAccess.args).toContain(boundWs)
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
      const restricted = wrapTraexWithOsIsolation({
        backend: 'traex',
        command: process.execPath,
        args: ['--version'],
        cwd: ws,
        env: baseEnv,
        sessionId: 'sess-tainted-restricted',
        turnIsolationScope: { sessionId: 'sess-tainted-restricted', tainted: true, boundWorkspace: boundWs },
        ...restrictedOpts,
      })
      if (process.platform === 'linux' && restricted.command.endsWith('bwrap')) {
        expect(restricted.args).toContain('--unshare-net')
        expect(restricted.args).toContain(boundWs)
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
