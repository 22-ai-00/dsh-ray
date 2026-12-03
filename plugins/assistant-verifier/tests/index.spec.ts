import { Context } from '@deepseek-ai/cordis'
import { readFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'
import { parseDocument } from 'yaml'
import { apply, name, version } from '../src/index.ts'

const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as {
  version: string
}

describe('dsh-ray-assistant-verifier', () => {
  it('exposes stable plugin identity', () => {
    expect(name).toBe('dsh-ray-assistant-verifier')
    expect(version).toBe(manifest.version)
  })

  it('ships requireAcceptance: false alongside profiles: [] in bundled cordis.patch.yml so ordinary chat is not deadlocked', () => {
    const raw = readFileSync(new URL('../cordis.patch.yml', import.meta.url), 'utf8')
    const rows = parseDocument(raw).toJS() as Array<{ insert?: Array<{ id?: string; config?: Record<string, unknown> }> }>
    const verifierRow = rows[0]?.insert?.find(entry => entry.id === 'dsh-ray-assistant-verifier')
    expect(verifierRow).toBeDefined()
    expect(verifierRow?.config?.['profiles']).toEqual([])
    expect(verifierRow?.config?.['requireAcceptance']).toBe(false)
  })

  it('loads through the Cordis entrypoint, defaults requireAcceptance to true, and supports explicit false opt-out', async () => {
    const ctx = new Context()
    apply(ctx, { databasePath: ':memory:', tickIntervalMs: 0 })
    const service = ctx.assistantVerifier
    expect(service.health().requireAcceptance).toBe(true)
    expect(service.continuations()).toEqual([])
    await ctx.fiber.restart()
    expect(() => service.continuations()).toThrow('disposed')

    const optOutCtx = new Context()
    apply(optOutCtx, { databasePath: ':memory:', tickIntervalMs: 0, requireAcceptance: false })
    expect(optOutCtx.assistantVerifier.health().requireAcceptance).toBe(false)
    await optOutCtx.fiber.restart()
  })
})
