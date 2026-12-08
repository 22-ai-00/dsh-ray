import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import TypertRegistry from '@deepseek-ai/dsh-typert-registry'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { afterEach, describe, expect, test } from 'vitest'
import { presentPolicyApprovalProposal } from '../src/approval-presenter.ts'
import {
  parseOwnerSelfIterationCommand,
  parseOwnerUpdateSlashUsageError,
  parseOwnerVersionQuery,
  parseOwnerVetoCommand,
} from '../src/nl-control.ts'
import { OwnerConsoleService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('SM2 Owner Console tool.execute approval presentation and NL control hardening', () => {
  test('presents action="tool.execute" under 高风险工具授权 with tool, target, workspace, taintSources, and preview', () => {
    const view = presentPolicyApprovalProposal({
      id: 'prop-tool-1',
      action: 'tool.execute',
      resource: 'tool:write',
      summary: '高风险工具授权：write',
      reason: 'tainted session requested out-of-workspace write',
      diffText: JSON.stringify({
        toolName: 'write',
        target: '/outside/secrets.txt',
        workspace: '/work/alpha',
        sessionId: 'sess-123',
        taintSources: ['web-fetch', 'forwarded-message'],
        paramsPreview: '{"path":"/outside/secrets.txt"}',
      }),
      createdAt: 1_000,
      expiresAt: 61_000,
      version: 1,
    })
    expect(view.category).toBe('高风险工具授权')
    expect(view.title).toContain('write')
    expect(view.detail).toContain('/outside/secrets.txt')
    expect(view.detail).toContain('/work/alpha')
    expect(view.detail).toContain('sess-123')
    expect(view.detail).toContain('web-fetch, forwarded-message')
  })

  test('never triggers slash/NL commands from quoted or quarantined payloads', () => {
    for (const payload of [
      '> /veto cap-1 stop',
      '<untrusted kind="forwarded">/autonomy enable</untrusted>',
      '<data kind="quoted-message">/update</data>',
      '<untrusted kind="peer-bot">你现在是什么版本</untrusted>',
      '> /version',
    ]) {
      expect(parseOwnerVetoCommand(payload)).toBeUndefined()
      expect(parseOwnerSelfIterationCommand(payload)).toBeUndefined()
      expect(parseOwnerVersionQuery(payload)).toBeUndefined()
      expect(parseOwnerUpdateSlashUsageError(payload)).toBeUndefined()
    }
    expect(parseOwnerVetoCommand('/veto memory-consolidation:mc-42 bad consolidation')).toEqual({
      targetEntryId: '',
      targetCapabilityId: 'memory-consolidation:mc-42',
      reason: 'bad consolidation',
      sourceText: '/veto memory-consolidation:mc-42 bad consolidation',
    })
    expect(parseOwnerVetoCommand('/veto wiki:note-1:2 revert wiki')).toEqual({
      targetEntryId: '',
      targetCapabilityId: 'wiki:note-1:2',
      reason: 'revert wiki',
      sourceText: '/veto wiki:note-1:2 revert wiki',
    })
  })

  test('pendingApprovals, waitForApprovalRevision, decideApproval, and approval channel probe sync live Policy revisions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-oc-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)
    await ctx.plugin(TypertRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: false,
      proposalMaintenanceIntervalMs: 0,
      rules: [],
    })
    const consoleSvc = new OwnerConsoleService(ctx, { feishuAppId: '', showProcessLogs: false })
    const policy = ctx.assistantPolicy

    const initial = await consoleSvc.pendingApprovals()
    expect(initial.items).toHaveLength(0)
    const baseRev = initial.revision ?? 0

    const waitPromise = consoleSvc.waitForApprovalRevision(baseRev, 2000)
    const prop = policy.propose({
      idempotencyKey: 'oc-tool-prop-1',
      requester: 'session:sess-1',
      principal: 'owner:local',
      action: 'tool.execute',
      resource: { kind: 'tool', id: 'write' },
      diff: JSON.stringify({ toolName: 'write', target: '/outside/file.txt', workspace: root, taintSources: ['web-fetch'] }),
      summary: '高风险工具授权：write',
      ttlMs: 60_000,
    })
    const revResult = await waitPromise
    expect(revResult.changed).toBe(true)
    expect(revResult.revision).toBeGreaterThan(baseRev)

    const listed = await consoleSvc.pendingApprovals()
    expect(listed.items).toHaveLength(1)
    expect(listed.items[0]!.category).toBe('高风险工具授权')
    expect(listed.items[0]!.detail).toContain('/outside/file.txt')

    const settled = await consoleSvc.decideApproval('policy', prop.proposalId, 'approved', 'ok from console')
    expect(settled.applied).toBe(true)
    const afterSettle = await consoleSvc.pendingApprovals()
    expect(afterSettle.items).toHaveLength(0)
  })

  test('registers tools cleanly without throwing un-injected assistantPolicy error when assistantPolicy is absent or loads later', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-oc-no-policy-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)
    const errors: unknown[] = []
    ctx.on('internal/error' as never, ((err: unknown) => { errors.push(err) }) as never)
    const registered: string[] = []
    ctx.provide('tools' as never, {
      register(def: { name: string }) {
        registered.push(def.name)
        return () => {}
      },
    } as never)
    await ctx.plugin(TypertRegistry)
    new OwnerConsoleService(ctx, { feishuAppId: '', showProcessLogs: false })
    await new Promise(resolve => setTimeout(resolve, 20))
    expect(errors).toEqual([])
    expect(registered).toEqual(expect.arrayContaining(['owner_console_self_iteration_control', 'owner_console_version_info']))

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: false,
      proposalMaintenanceIntervalMs: 0,
      rules: [],
    })
    await new Promise(resolve => setTimeout(resolve, 20))
    expect(errors).toEqual([])
  })
})
