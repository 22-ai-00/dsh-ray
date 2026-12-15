import { lstatSync, mkdirSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { wrapTraexWithOsIsolation } from '../src/isolation.ts'

const temporaryRoots: string[] = []

afterEach(async () => {
  vi.unstubAllEnvs()
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('SM2 TraeX ACP TurnIsolationScope OS sandbox enforcement', () => {
  test('confines workspace root while keeping network under default danger-full-access, and enforces --unshare-net in restricted modes when TurnIsolationScope is tainted', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-traex-iso-'))
    temporaryRoots.push(root)
    const ws = join(root, 'ws')
    const boundWs = join(root, 'bound-ws')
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

  test('injects synthetic nonexistent DBUS_SESSION_BUS_ADDRESS on Linux only for agy default unified-session file tokens without forwarding host D-Bus', async () => {
    if (process.platform !== 'linux') return

    const root = await mkdtemp(join(tmpdir(), 'sm2-agy-unified-'))
    temporaryRoots.push(root)
    const fakeHome = join(root, 'home')
    const geminiDir = join(fakeHome, '.gemini')
    const agyDir = join(geminiDir, 'antigravity-cli')
    const fakeDsh = join(fakeHome, '.dsh')
    const fakeRay = join(fakeHome, '.ray')
    const ws = join(root, 'ws')
    mkdirSync(agyDir, { recursive: true, mode: 0o700 })
    mkdirSync(fakeDsh, { recursive: true, mode: 0o700 })
    mkdirSync(join(fakeRay, 'kernel'), { recursive: true, mode: 0o700 })
    mkdirSync(ws, { recursive: true, mode: 0o700 })

    vi.stubEnv('HOME', fakeHome)
    vi.stubEnv('DSH_HOME', fakeDsh)
    vi.stubEnv('RAY_HOME', fakeRay)

    const tokenPath = join(agyDir, 'antigravity-oauth-token-unified')
    const defaultFlagPath = join(geminiDir, 'antigravity-unified-session')
    const fileFlagPath = join(agyDir, 'antigravity-oauth-token-unified-session')

    const callerEnv = {
      PATH: process.env['PATH'] ?? '/usr/bin:/bin',
      HOME: fakeHome,
      DBUS_SESSION_BUS_ADDRESS: 'unix:path=/run/user/1000/bus',
      XDG_RUNTIME_DIR: '/run/user/1000',
    }

    // 1. Default unified-session layout (file token + ~/.gemini/antigravity-unified-session, no file-mode flag):
    //    injects synthetic /proc/nonexistent address while scrubbing host D-Bus and XDG_RUNTIME_DIR.
    writeFileSync(tokenPath, 'placeholder', { mode: 0o600 })
    writeFileSync(defaultFlagPath, '', { mode: 0o600 })

    const agyDefault = wrapTraexWithOsIsolation({
      backend: 'agy',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: callerEnv,
    })
    try {
      expect(agyDefault.env['DBUS_SESSION_BUS_ADDRESS']).toBe('unix:path=/proc/nonexistent')
      expect(agyDefault.env['XDG_RUNTIME_DIR']).toBeUndefined()
      if (agyDefault.command.endsWith('bwrap')) {
        expect(agyDefault.args).toContain('DBUS_SESSION_BUS_ADDRESS')
        expect(agyDefault.args).toContain('unix:path=/proc/nonexistent')
        expect(agyDefault.args).not.toContain('unix:path=/run/user/1000/bus')
        expect(agyDefault.args).not.toContain('XDG_RUNTIME_DIR')
        const uid = process.getuid?.()
        if (typeof uid === 'number') {
          const hostBusPath = `/run/user/${uid}/bus`
          let busExists = false
          try {
            lstatSync(hostBusPath)
            busExists = true
          } catch {
            busExists = false
          }
          if (busExists) {
            const busIdx = agyDefault.args.lastIndexOf(hostBusPath)
            expect(busIdx).toBeGreaterThanOrEqual(2)
            expect(agyDefault.args[busIdx - 2]).toBe('--ro-bind')
          }
        }
      }
    } finally {
      agyDefault.cleanup()
    }

    // 2. traex backend never receives the agy D-Bus sentinel even when the same files exist.
    const traexSameHome = wrapTraexWithOsIsolation({
      backend: 'traex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: callerEnv,
    })
    try {
      expect(traexSameHome.env['DBUS_SESSION_BUS_ADDRESS']).toBeUndefined()
      if (traexSameHome.command.endsWith('bwrap')) {
        expect(traexSameHome.args).not.toContain('DBUS_SESSION_BUS_ADDRESS')
      }
    } finally {
      traexSameHome.cleanup()
    }

    // 3. When file-mode unified sentinel already exists (e.g. AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 login),
    //    no synthetic DBUS_SESSION_BUS_ADDRESS is injected.
    writeFileSync(fileFlagPath, '', { mode: 0o600 })
    const agyFileMode = wrapTraexWithOsIsolation({
      backend: 'agy',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: callerEnv,
    })
    try {
      expect(agyFileMode.env['DBUS_SESSION_BUS_ADDRESS']).toBeUndefined()
      if (agyFileMode.command.endsWith('bwrap')) {
        expect(agyFileMode.args).not.toContain('DBUS_SESSION_BUS_ADDRESS')
      }
    } finally {
      agyFileMode.cleanup()
    }
    unlinkSync(fileFlagPath)

    // 4. Keyring-only / unauthenticated state (no file token on disk): never injects the sentinel.
    unlinkSync(tokenPath)
    const agyNoToken = wrapTraexWithOsIsolation({
      backend: 'agy',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: callerEnv,
    })
    try {
      expect(agyNoToken.env['DBUS_SESSION_BUS_ADDRESS']).toBeUndefined()
      if (agyNoToken.command.endsWith('bwrap')) {
        expect(agyNoToken.args).not.toContain('DBUS_SESSION_BUS_ADDRESS')
      }
    } finally {
      agyNoToken.cleanup()
    }

    // 5. Symlink sentinel leaf is rejected (lstatSync.isFile() only).
    writeFileSync(tokenPath, 'placeholder', { mode: 0o600 })
    unlinkSync(defaultFlagPath)
    symlinkSync(tokenPath, defaultFlagPath)
    const agySymlinkFlag = wrapTraexWithOsIsolation({
      backend: 'agy',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: callerEnv,
    })
    try {
      expect(agySymlinkFlag.env['DBUS_SESSION_BUS_ADDRESS']).toBeUndefined()
      if (agySymlinkFlag.command.endsWith('bwrap')) {
        expect(agySymlinkFlag.args).not.toContain('DBUS_SESSION_BUS_ADDRESS')
      }
    } finally {
      agySymlinkFlag.cleanup()
    }
  })
})
