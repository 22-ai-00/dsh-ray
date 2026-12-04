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
  test('drops extraWritablePaths, binds workspace, and unshares network when TurnIsolationScope is tainted', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-coding-iso-'))
    temporaryRoots.push(root)
    const ws = join(root, 'ws')
    const boundWs = join(root, 'bound-ws')
    const extraDir = join(root, 'extra-writable')
    mkdirSync(ws, { recursive: true })
    mkdirSync(boundWs, { recursive: true })
    mkdirSync(extraDir, { recursive: true })

    const untainted = wrapCodingCliWithOsIsolation({
      provider: 'codex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: process.env,
      extraWritablePaths: [extraDir],
      sessionId: 'sess-clean',
      turnIsolationScope: { sessionId: 'sess-clean', tainted: false },
    })
    if (process.platform === 'linux' && untainted.command.endsWith('bwrap')) {
      expect(untainted.args).not.toContain('--unshare-net')
      expect(untainted.args).toContain(extraDir)
    }
    untainted.cleanup()

    const tainted = wrapCodingCliWithOsIsolation({
      provider: 'codex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: process.env,
      extraWritablePaths: [extraDir],
      sessionId: 'sess-tainted',
      turnIsolationScope: { sessionId: 'sess-tainted', tainted: true, boundWorkspace: boundWs },
    })
    if (process.platform === 'linux' && tainted.command.endsWith('bwrap')) {
      expect(tainted.args).toContain('--unshare-net')
      expect(tainted.args).toContain(boundWs)
      expect(tainted.args).not.toContain(extraDir)
    }
    tainted.cleanup()
  })
})
