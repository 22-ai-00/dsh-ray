import { Context } from '@deepseek-ai/cordis'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, expect, test } from 'vitest'
import * as entrypoint from '../src/index.ts'

const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as {
  version: string
  dependencies: Record<string, string>
  peerDependencies: Record<string, string>
}
const bundle = readFileSync(new URL('../cordis.patch.yml', import.meta.url), 'utf8')

describe('dsh-ray-assistant-automations', () => {
  test('exports the public service/types but not mutable store or runner internals', () => {
    expect(entrypoint.name).toBe('dsh-ray-assistant-automations')
    expect(entrypoint.version).toBe(manifest.version)
    expect(entrypoint.AssistantAutomationsService).toBeTypeOf('function')
    expect((entrypoint as Record<string, unknown>)['AutomationStore']).toBeUndefined()
    expect((entrypoint as Record<string, unknown>)['AutomationCoordinator']).toBeUndefined()
    expect((entrypoint as Record<string, unknown>)['AutomationProposalManager']).toBeUndefined()
  })

  test('ships active scheduler default and verified rc.1 peers', () => {
    expect(bundle).not.toContain('dshHomePath(')
    expect(bundle).toContain('- assistantPolicy')
    expect(bundle).toContain('schedulerEnabled: true')
    expect(bundle).toContain('allowUnbudgetedExecution: false')
    expect(manifest.dependencies['@deepseek-ai/schemastery']).toBe('catalog:')
    expect(manifest.peerDependencies['@deepseek-ai/dsh-agent']).toBe('>=0.2.2-rc.5 <0.3.0')
    expect(manifest.peerDependencies['@dsh-ray/assistant-policy']).toBe('>=0.1.0 <0.3.0')

    const parsed = entrypoint.AssistantAutomationsService.Config({
      databasePath: join(tmpdir(), 'automations.sqlite'),
      runsPath: join(tmpdir(), 'runs'),
    })
    expect(parsed.schedulerEnabled).toBe(true)
    expect(parsed.allowUnbudgetedExecution).toBe(false)
  })

  test('loads through apply with omitted schedulerEnabled when assistant-policy is already composed', async () => {
    const root = mkdtempSync(join(tmpdir(), 'assistant-automations-entry-'))
    const ctx = new Context()
    try {
      new AssistantPolicyService(ctx, { databasePath: join(root, 'policy.sqlite'), rules: [] })
      entrypoint.apply(ctx, {
        databasePath: join(root, 'automations.sqlite'),
        runsPath: join(root, 'runs'),
      })
      expect(ctx.assistantAutomations).toBeDefined()
      await ctx.fiber.restart()
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })
})
