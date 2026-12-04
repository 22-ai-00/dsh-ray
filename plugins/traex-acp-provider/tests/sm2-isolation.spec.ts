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
  test('switches to --unshare-net and confines workspace root when TurnIsolationScope is tainted', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-traex-iso-'))
    temporaryRoots.push(root)
    const ws = join(root, 'ws')
    const boundWs = join(root, 'bound-ws')
    const { mkdirSync } = await import('node:fs')
    mkdirSync(ws, { recursive: true })
    mkdirSync(boundWs, { recursive: true })

    const untainted = wrapTraexWithOsIsolation({
      backend: 'traex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: process.env,
      sessionId: 'sess-clean',
      turnIsolationScope: { sessionId: 'sess-clean', tainted: false },
    })
    if (process.platform === 'linux' && untainted.command.endsWith('bwrap')) {
      expect(untainted.args).not.toContain('--unshare-net')
    }
    untainted.cleanup()

    const tainted = wrapTraexWithOsIsolation({
      backend: 'traex',
      command: process.execPath,
      args: ['--version'],
      cwd: ws,
      env: process.env,
      sessionId: 'sess-tainted',
      turnIsolationScope: { sessionId: 'sess-tainted', tainted: true, boundWorkspace: boundWs },
    })
    if (process.platform === 'linux' && tainted.command.endsWith('bwrap')) {
      expect(tainted.args).toContain('--unshare-net')
      expect(tainted.args).toContain(boundWs)
    }
    tainted.cleanup()
  })
})
