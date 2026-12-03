import { Context } from '@deepseek-ai/cordis'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import {
  AssistantDeliveryService,
  installDiagnosticStderrExporter,
  redactDiagnosticSecrets,
} from '../src/index.ts'

const cleanupDirs: string[] = []
afterEach(() => {
  vi.restoreAllMocks()
  for (const dir of cleanupDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true })
  }
})

describe('installDiagnosticStderrExporter', () => {
  it('skips installation when profileContext is absent unless forced', () => {
    const ctx = new Context()
    const lines: string[] = []
    const installed = installDiagnosticStderrExporter(ctx, { write: line => { lines.push(line) } })
    expect(installed).toBeUndefined()
    ctx.logger.warn('should not be exported without profileContext')
    expect(lines).toEqual([])
  })

  it('exports warn and error records to stderr when profileContext exists, ignores info/debug, deduplicates, and cleans up on dispose', async () => {
    const ctx = new Context()
    ctx.provide('profileContext' as never, { name: 'web', home: '/tmp/dsh', dir: '/tmp/dsh/profiles/web' } as never)
    const lines: string[] = []
    const dispose1 = installDiagnosticStderrExporter(ctx, { write: line => { lines.push(line) } })
    const dispose2 = installDiagnosticStderrExporter(ctx, { write: line => { lines.push(line) } })
    expect(dispose1).toBeTypeOf('function')
    expect(dispose2).toBeUndefined()

    ctx.logger.debug('debug-noise')
    ctx.logger.info('info-noise')
    ctx.logger.warn('assistant-delivery: acceptance-profile-missing for session %s', 'abcd1234')
    ctx.logger.error('assistant-delivery: fatal runtime error')

    expect(lines).toHaveLength(2)
    expect(lines[0]).toMatch(/^\[[^\]]+\] \[WARN\] \[[^\]]+\] assistant-delivery: acceptance-profile-missing for session abcd1234\n$/u)
    expect(lines[1]).toMatch(/^\[[^\]]+\] \[ERROR\] \[[^\]]+\] assistant-delivery: fatal runtime error\n$/u)

    await ctx.fiber.dispose()
    ctx.logger.warn('after-dispose-should-not-emit')
    expect(lines).toHaveLength(2)
  })

  it('redacts tokens, API keys, URL credentials, and private keys while keeping diagnostic paths and codes readable', () => {
    const raw = [
      'assistant-delivery: acceptance-profile-missing at ~/.dsh/profiles/web/cordis.patch.yml',
      'Authorization: Bearer secret-token-12345',
      'api_key=sk-proj-1234567890abcdef',
      'https://alice:topsecret@example.com/hook?token=live_tok_999&ok=1',
      '-----BEGIN PRIVATE KEY-----\nMIIEvAIBADAN\n-----END PRIVATE KEY-----',
    ].join(' | ')
    const redacted = redactDiagnosticSecrets(raw)
    expect(redacted).toContain('acceptance-profile-missing')
    expect(redacted).toContain('~/.dsh/profiles/web/cordis.patch.yml')
    expect(redacted).not.toContain('secret-token-12345')
    expect(redacted).not.toContain('sk-proj-1234567890abcdef')
    expect(redacted).not.toContain('topsecret')
    expect(redacted).not.toContain('live_tok_999')
    expect(redacted).not.toContain('MIIEvAIBADAN')
    expect(redacted).toContain('[REDACTED_KEY]')
  })

  it('wires stderr diagnostic export automatically in AssistantDeliveryService under a DSH profileContext', async () => {
    const root = mkdtempSync(join(tmpdir(), 'assistant-delivery-stderr-'))
    cleanupDirs.push(root)
    const stderrChunks: string[] = []
    const writeSpy = vi.spyOn(process.stderr, 'write').mockImplementation(((chunk: string | Uint8Array) => {
      stderrChunks.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString('utf8'))
      return true
    }) as typeof process.stderr.write)

    const ctx = new Context()
    ctx.provide('profileContext' as never, { name: 'web', home: root, dir: join(root, 'profiles', 'web') } as never)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: false,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      spoolPath: join(root, 'spool'),
      defaultWorkspace: root,
      defaultAgentPreset: 'primary',
    })

    ctx.logger.warn('assistant-delivery: acceptance-profile-missing for session deadbeef')
    expect(writeSpy).toHaveBeenCalled()
    expect(stderrChunks.join('')).toContain('[WARN]')
    expect(stderrChunks.join('')).toContain('acceptance-profile-missing for session deadbeef')
    await ctx.fiber.dispose()
  })
})
