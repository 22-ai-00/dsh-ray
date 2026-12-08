import { Context } from '@deepseek-ai/cordis'
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { readFileSync } from 'node:fs'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { apply, Config, name, version } from '../src/index.ts'

const roots: string[] = []
afterEach(async () => Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))))

const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as {
  version: string
  dependencies?: Record<string, string>
}
const patch = readFileSync(new URL('../cordis.patch.yml', import.meta.url), 'utf8')

describe('personal-assistant core meta-bundle', () => {
  test('has a stable package entrypoint and exact four core dependencies', () => {
    expect(name).toBe('dsh-ray-personal-assistant')
    expect(version).toBe(manifest.version)
    expect(manifest.dependencies).toMatchObject({
      '@dsh-ray/assistant-automations': 'workspace:*',
      '@dsh-ray/assistant-policy': 'workspace:*',
      '@dsh-ray/personal-memory': 'workspace:*',
      '@dsh-ray/personal-wiki': 'workspace:*',
    })
  })

  test('mounts one unique meta row and grants local foreground Agents every mounted capability by default', () => {
    expect([...patch.matchAll(/^(?:- id:| {4}- id:) (\S+)$/gm)].map(match => match[1]))
      .toEqual(['permission', 'dsh-ray-personal-assistant'])
    expect(patch).toContain("name: '@dsh-ray/personal-assistant'")
    expect(patch).toContain('id: dsh-ray-foreground-capability-*')
    expect(patch).toMatch(/subject:\s+kind: agent\s+id: ['"]\*['"]\s+workspace: ['"]\*['"]/u)
    expect(patch).toMatch(/actions:\s+- ['"]\*['"]\s+resource:\s+kind: ['"]\*['"]\s+id: ['"]\*['"]/u)
    expect(patch).toMatch(/context:\s+initiators:\s+- foreground/u)
    expect(patch).toContain('budgets: []')
    expect(patch).toContain('approvalMode: autonomous')
    expect(patch).toContain('schedulerEnabled: true')
    expect(patch).toContain('id: ray-baseline:bg-automation')
    expect(patch).toContain('id: ray-baseline:external-webhook-accept')
    expect(patch).toContain('id: ray-baseline:bg-agent-filesystem')
    expect(patch).toContain('id: ray-baseline:owner-dm-agent-filesystem')
    expect(patch).not.toContain('@dsh-ray/assistant-delivery')
    expect(patch).not.toContain('@dsh-ray/lark-channel')
  })

  test('configures native ask and full, leaving reserved Auto to live Policy registration', () => {
    expect(patch).toMatch(/- id: permission\s+name: '@deepseek-ai\/dsh-permission-presets'/u)
    expect(patch).toMatch(/presets:\s+workspace-write:\s+sandbox: workspace-write\s+approval: ask\s+name: 请求批准/u)
    expect(patch).not.toMatch(/^\s+auto:/mu)
    expect(patch).toMatch(/danger-full-access:\s+sandbox: danger-full-access\s+approval: never/u)
    expect(patch).toContain('defaultPreset: danger-full-access')
    expect(patch).not.toMatch(/^\s+read-only:/mu)
  })

  test('composes the four public Cordis services in one plugin lifecycle', async () => {
    const root = await mkdtemp(join(tmpdir(), 'personal-assistant-meta-'))
    roots.push(root)
    const ctx = new Context()
    await apply(ctx, {
      assistantPolicy: { databasePath: join(root, 'policy.sqlite'), rules: [{
        id: 'dsh-ray-foreground-capability-*',
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace: '*' },
        actions: ['*'],
        resource: { kind: '*', id: '*' },
        context: { initiators: ['foreground'] },
      }], budgets: [] },
      personalMemory: { databasePath: join(root, 'memory.sqlite') },
      personalWiki: { vaultRoot: join(root, 'vault'), databasePath: join(root, 'wiki.sqlite') },
      assistantAutomations: { databasePath: join(root, 'automations.sqlite'), runsPath: join(root, 'runs'),
        schedulerEnabled: false },
    })
    expect(ctx.assistantPolicy.health()).toMatchObject({ emergencyStop: false })
    expect(ctx.personalMemory.health()).toMatchObject({ activeRecords: 0 })
    expect(ctx.personalMemory.automaticLearningStatus()).toEqual({
      enabled: true,
      mode: 'default-pending-grant',
      configured: false,
    })
    expect(ctx.personalWiki.health()).toMatchObject({ pages: 0 })
    expect(ctx.assistantAutomations.health()).toMatchObject({ activeAutomations: 0 })
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'agent', id: 'standard', workspace: '/work/local' },
      action: 'execute',
      resource: { kind: 'tool', id: 'skill' },
      context: { initiator: 'foreground' },
    })).toMatchObject({ effect: 'allow', ruleId: 'dsh-ray-foreground-capability-*' })
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'agent', id: 'standard', workspace: '/work/local' },
      action: 'execute',
      resource: { kind: 'tool', id: 'skill' },
      context: { initiator: 'external' },
    })).toMatchObject({ effect: 'deny', reasonCode: 'default-deny' })
    await ctx.fiber.restart()
  })

  test('supports personalMemory.automaticLearning false opt-out and signed grant pass-through', async () => {
    const root = await mkdtemp(join(tmpdir(), 'personal-assistant-learning-'))
    roots.push(root)

    const disabledCtx = new Context()
    await apply(disabledCtx, {
      assistantPolicy: { databasePath: join(root, 'policy-disabled.sqlite'), rules: [], budgets: [] },
      personalMemory: { databasePath: join(root, 'memory-disabled.sqlite'), automaticLearning: false, reconcileIntervalMs: 0 },
      personalWiki: { vaultRoot: join(root, 'vault-disabled'), databasePath: join(root, 'wiki-disabled.sqlite') },
      assistantAutomations: { databasePath: join(root, 'automations-disabled.sqlite'), runsPath: join(root, 'runs-disabled'), schedulerEnabled: false },
    })
    expect(disabledCtx.personalMemory.automaticLearningStatus()).toEqual({
      enabled: false,
      mode: 'disabled',
      configured: false,
    })
    await disabledCtx.fiber.restart()

    const grantedCtx = new Context()
    const owner = {
      authorityId: 'owner-route',
      authorityHash: 'a'.repeat(64),
      principalId: 'lark/app/tenant/owner',
      principalRecordId: 'owner-row',
      principalVersion: 1,
      workspace: root,
      agentPreset: 'primary',
    }
    await apply(grantedCtx, {
      assistantPolicy: { databasePath: join(root, 'policy-granted.sqlite'), rules: [], budgets: [] },
      personalMemory: {
        databasePath: join(root, 'memory-granted.sqlite'),
        reconcileIntervalMs: 0,
        automaticLearning: {
          authorityId: 'adopt-grant',
          owner,
          reviewAuthorityId: 'review-grant',
          reviewAuthorityDigest: 'b'.repeat(64),
          expiresAt: Date.now() + 60_000,
          maxMutations: 5,
          maxTotalContentBytes: 4096,
          maxRecordTtlMs: 60_000,
          kinds: ['fact', 'experience'],
          operations: ['add', 'replace', 'remove'],
        },
      },
      personalWiki: { vaultRoot: join(root, 'vault-granted'), databasePath: join(root, 'wiki-granted.sqlite') },
      assistantAutomations: { databasePath: join(root, 'automations-granted.sqlite'), runsPath: join(root, 'runs-granted'), schedulerEnabled: false },
    })
    expect(grantedCtx.personalMemory.automaticLearningStatus()).toEqual({
      enabled: true,
      mode: 'signed-grant',
      configured: true,
    })
    await grantedCtx.fiber.restart()
  })

  test('installs Host OS/process kernel isolation on ctx.subprocess when Ray Home is active', async () => {
    const root = await mkdtemp(join(tmpdir(), 'personal-assistant-iso-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ws = join(root, 'workspace')
    await mkdir(ws, { mode: 0o755 })

    const ctx = new Context()
    let seenArgv: readonly string[] = []
    ctx.provide('subprocess' as never, {
      spawn(spec: { argv: readonly string[]; cwd: string }) {
        seenArgv = spec.argv
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string }) {
        seenArgv = spec.argv
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
    } as never)

    await apply(ctx, {
      assistantPolicy: { databasePath: join(root, 'policy.sqlite'), rayHome, rules: [], budgets: [] },
      personalMemory: { databasePath: join(root, 'memory.sqlite'), automaticLearning: false, reconcileIntervalMs: 0 },
      personalWiki: { vaultRoot: join(root, 'vault'), databasePath: join(root, 'wiki.sqlite') },
      assistantAutomations: { databasePath: join(root, 'automations.sqlite'), runsPath: join(root, 'runs'), schedulerEnabled: false },
    })

    await mkdir(join(rayHome, 'credentials'), { recursive: true, mode: 0o700 })
    await writeFile(join(rayHome, 'credentials', 'token.json'), '{"secret":true}', { mode: 0o600 })

    const runtime = ctx.get('subprocess' as never) as unknown as { spawn(spec: unknown): { done: Promise<unknown> } }
    const handle = runtime.spawn({
      argv: ['/bin/sh', '-c', 'cat'],
      cwd: ws,
      stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
      graceMs: 1000,
    })
    await handle.done
    expect(seenArgv[0]).toBe('/usr/bin/bwrap')
    expect(seenArgv).toContain(join(rayHome, 'kernel'))
    expect(seenArgv).toContain(join(rayHome, 'energy'))
    expect(seenArgv).toContain(join(rayHome, 'credentials'))
    await ctx.fiber.dispose()
  })

  test('minimizes cascade teardown on benign assistantPolicy and sub-plugin updates while restarting on structural changes', async () => {
    const root = await mkdtemp(join(tmpdir(), 'personal-assistant-cascade-'))
    roots.push(root)
    const ctx = new Context()
    const baseConfig = {
      assistantPolicy: {
        rayHome: false as const,
        databasePath: join(root, 'policy.sqlite'),
        toolDefaultEffect: 'deny' as const,
        rules: [],
        budgets: [],
      },
      personalMemory: {
        databasePath: join(root, 'memory.sqlite'),
        automaticLearning: false,
        reconcileIntervalMs: 0,
      },
      personalWiki: {
        vaultRoot: join(root, 'vault'),
        databasePath: join(root, 'wiki.sqlite'),
      },
      assistantAutomations: {
        databasePath: join(root, 'automations.sqlite'),
        runsPath: join(root, 'runs'),
        schedulerEnabled: false,
      },
    }

    const metaFiber = ctx.plugin({ name, Config, apply }, baseConfig)
    await metaFiber

    const policyDisposals = vi.fn()
    const deliveryDisposals = vi.fn()
    const larkDisposals = vi.fn()

    const deliveryStub = ctx.plugin({
      name: 'stub-delivery',
      inject: ['assistantPolicy'],
      apply(dCtx) {
        dCtx.effect(() => () => { deliveryDisposals() })
      },
    })
    const larkStub = ctx.plugin({
      name: 'stub-lark',
      inject: ['assistantPolicy'],
      apply(lCtx) {
        lCtx.effect(() => () => { larkDisposals() })
      },
    })
    await Promise.all([deliveryStub, larkStub])

    const unwrap = (v: unknown) => (v as Record<symbol, unknown>)[Symbol.for('cordis.original')] ?? v
    const initialDeliveryUid = deliveryStub.uid
    const initialLarkUid = larkStub.uid
    const initialPolicyService = unwrap(ctx.get('assistantPolicy'))
    ctx.on('internal/service', (serviceName) => {
      if (serviceName === 'assistantPolicy') policyDisposals()
    })

    // 1. Benign assistantPolicy rule/budget/interval update -> zero downstream cascade!
    await metaFiber.update({
      ...baseConfig,
      assistantPolicy: {
        ...baseConfig.assistantPolicy,
        proposalMaintenanceIntervalMs: 30_000,
        rules: [
          {
            id: 'allow-read',
            effect: 'allow',
            subject: { kind: 'agent', id: '*', workspace: '*' },
            actions: ['execute'],
            resource: { kind: 'tool', id: 'read' },
            context: { initiators: ['foreground'] },
          },
        ],
        budgets: [
          { id: 'bg-cap', metric: 'runs', limit: 10, periodMs: 60_000, scope: 'global' },
        ],
      },
    }, true)

    expect(deliveryDisposals).not.toHaveBeenCalled()
    expect(larkDisposals).not.toHaveBeenCalled()
    expect(policyDisposals).not.toHaveBeenCalled()
    expect(deliveryStub.uid).toBe(initialDeliveryUid)
    expect(larkStub.uid).toBe(initialLarkUid)
    expect(unwrap(ctx.get('assistantPolicy'))).toBe(initialPolicyService)
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'agent', id: 'standard', workspace: '/work/local' },
      action: 'execute',
      resource: { kind: 'tool', id: 'read' },
      context: { initiator: 'foreground' },
    })).toMatchObject({ effect: 'allow', ruleId: 'allow-read' })

    // 2. Sibling child updates (personalMemory / assistantAutomations) -> restart ONLY that child, keep Policy & downstream active!
    const initialMemoryService = unwrap(ctx.get('personalMemory'))
    await metaFiber.update({
      ...baseConfig,
      assistantPolicy: {
        ...baseConfig.assistantPolicy,
        proposalMaintenanceIntervalMs: 30_000,
        rules: [
          {
            id: 'allow-read',
            effect: 'allow',
            subject: { kind: 'agent', id: '*', workspace: '*' },
            actions: ['execute'],
            resource: { kind: 'tool', id: 'read' },
            context: { initiators: ['foreground'] },
          },
        ],
        budgets: [
          { id: 'bg-cap', metric: 'runs', limit: 10, periodMs: 60_000, scope: 'global' },
        ],
      },
      assistantAutomations: {
        ...baseConfig.assistantAutomations,
        schedulerEnabled: true,
      },
    }, true)
    expect(deliveryDisposals).not.toHaveBeenCalled()
    expect(larkDisposals).not.toHaveBeenCalled()
    expect(policyDisposals).not.toHaveBeenCalled()
    expect(unwrap(ctx.get('personalMemory'))).toBe(initialMemoryService)

    // 3. Structural/security boundary update (toolDefaultEffect) -> triggers full restart!
    await metaFiber.update({
      ...baseConfig,
      assistantPolicy: {
        ...baseConfig.assistantPolicy,
        toolDefaultEffect: 'allow',
      },
    }, true)
    expect(deliveryDisposals).toHaveBeenCalledTimes(1)
    expect(larkDisposals).toHaveBeenCalledTimes(1)
    expect(ctx.assistantPolicy.inspectHostConfiguration().toolDefaultEffect).toBe('allow')

    await ctx.fiber.dispose()
  })

  test('rolls back previously updated child fibers if a later sibling child fails during internal/update', async () => {
    const root = await mkdtemp(join(tmpdir(), 'personal-assistant-rollback-'))
    roots.push(root)
    const ctx = new Context()
    const baseConfig = {
      assistantPolicy: {
        rayHome: false as const,
        databasePath: join(root, 'policy.sqlite'),
        toolDefaultEffect: 'deny' as const,
        rules: [
          {
            id: 'r1-allow-read',
            effect: 'allow' as const,
            subject: { kind: 'agent' as const, id: '*', workspace: '*' },
            actions: ['execute'],
            resource: { kind: 'tool' as const, id: 'read' },
            context: { initiators: ['foreground' as const] },
          },
        ],
        budgets: [],
      },
      personalMemory: {
        databasePath: join(root, 'memory.sqlite'),
        automaticLearning: false,
        reconcileIntervalMs: 0,
      },
      personalWiki: {
        vaultRoot: join(root, 'vault'),
        databasePath: join(root, 'wiki.sqlite'),
      },
      assistantAutomations: {
        databasePath: join(root, 'automations.sqlite'),
        runsPath: join(root, 'runs'),
        schedulerEnabled: false,
      },
    }

    const metaFiber = ctx.plugin({ name, Config, apply }, baseConfig)
    await metaFiber

    const deliveryDisposals = vi.fn()
    const deliveryStub = ctx.plugin({
      name: 'stub-delivery-rollback',
      inject: ['assistantPolicy'],
      apply(dCtx) {
        dCtx.effect(() => () => { deliveryDisposals() })
      },
    })
    await deliveryStub

    // Force downstream child update (personalMemory) to fail after assistantPolicy succeeds in-place.
    const invalidMemoryPath = join(root, 'not-a-directory')
    await writeFile(invalidMemoryPath, 'occupied')
    await expect(metaFiber.update({
      ...baseConfig,
      assistantPolicy: {
        ...baseConfig.assistantPolicy,
        rules: [],
      },
      personalMemory: {
        ...baseConfig.personalMemory,
        databasePath: join(invalidMemoryPath, 'memory.sqlite'),
      },
    }, true)).rejects.toThrow()

    // Live AssistantPolicyService must be rolled back to match metaFiber.effectiveConfig and preserve downstream fibers.
    expect(deliveryDisposals).not.toHaveBeenCalled()
    expect((metaFiber.effectiveConfig as { assistantPolicy: { rules: unknown[] } }).assistantPolicy.rules).toHaveLength(1)
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'agent', id: 'standard', workspace: '/work/local' },
      action: 'execute',
      resource: { kind: 'tool', id: 'read' },
      context: { initiator: 'foreground' },
    })).toMatchObject({ effect: 'allow', ruleId: 'r1-allow-read' })

    await ctx.fiber.dispose()
  })
})
