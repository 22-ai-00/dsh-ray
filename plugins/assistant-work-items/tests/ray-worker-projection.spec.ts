import { Context } from '@deepseek-ai/cordis'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantWorkItemsService } from '../src/service.ts'
import { WorkItemStore } from '../src/store.ts'
import type { WorkItemChangeEvent } from '../src/types.ts'

const cleanups: Array<() => Promise<void>> = []
afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) await fn()
})

describe('syncRayWorkerTicket projection', () => {
  test('projects worker ticket lifecycle into work_item in observe mode without scope or dispatch rows', async () => {
    const root = await mkdtemp(join(tmpdir(), 'wi-ray-worker-sync-'))
    const dbPath = join(root, 'work-items.sqlite')
    const workRoot = join(root, 'workspaces')
    const ctx = new Context()
    cleanups.push(async () => {
      await ctx.fiber.restart()
      await rm(root, { recursive: true, force: true })
    })

    const service = new AssistantWorkItemsService(ctx, {
      enabled: true,
      mode: 'observe',
      databasePath: dbPath,
      workRoot,
    })

    const changes: WorkItemChangeEvent[] = []
    const off = service.onWorkItemChange(ev => changes.push(ev))
    cleanups.push(async () => { off() })

    const base = {
      ticketId: 'tkt_proj_alpha',
      sessionId: 'ray_worker_proj_alpha',
      title: 'Refactor worker ledger',
      objective: 'Sync ticket into WorkItems table cleanly',
      scopeSummary: 'repo only',
      sourceBindingId: 'binding-owner',
      principalId: 'lark:default:t:ou_owner',
      workspace: root,
      agentPreset: 'primary',
      usedTokens: 0,
      createdAt: 1_700_000_000_000,
    }

    service.syncRayWorkerTicket({
      ...base,
      status: 'running',
      updatedAt: 1_700_000_001_000,
    })

    service.syncRayWorkerTicket({
      ...base,
      status: 'handed_back',
      handbackReason: 'Need owner confirmation for deploy target',
      resultSummary: 'Code compiled; waiting on cluster choice',
      usedTokens: 450,
      updatedAt: 1_700_000_002_000,
    })

    service.syncRayWorkerTicket({
      ...base,
      status: 'completed',
      resultSummary: 'Deployed cleanly after confirmation',
      usedTokens: 900,
      updatedAt: 1_700_000_003_000,
    })

    service.syncRayWorkerTicket({
      ticketId: 'tkt_proj_beta',
      sessionId: 'ray_worker_proj_beta',
      title: 'Failing ticket',
      objective: 'Verify failed mapping',
      scopeSummary: 'tests only',
      principalId: 'lark:default:t:ou_owner',
      workspace: root,
      agentPreset: 'primary',
      status: 'failed',
      errorMessage: 'upstream error',
      usedTokens: 120,
      createdAt: 1_700_000_004_000,
      updatedAt: 1_700_000_005_000,
    })

    expect(changes.length).toBeGreaterThanOrEqual(4)
    expect(changes.filter(c => c.itemId === 'tkt_proj_alpha').length).toBe(3)
    expect(changes.filter(c => c.itemId === 'tkt_proj_beta').length).toBe(1)

    const health = service.health()
    expect(health.openItems).toBe(0)
    expect(service.settleOutcomes().failed).toBe(false)

    await ctx.fiber.restart()

    const rawDb = new DatabaseSync(dbPath, { readOnly: true })
    try {
      const alphaRow = rawDb.prepare('SELECT id, observed, state, lease_until, worker_automation_id, last_report_status FROM work_item WHERE id = ?').get('tkt_proj_alpha') as {
        id: string; observed: number; state: string; lease_until: number | null; worker_automation_id: string; last_report_status: string | null
      }
      expect(alphaRow).toEqual({
        id: 'tkt_proj_alpha',
        observed: 1,
        state: 'ready',
        lease_until: null,
        worker_automation_id: 'ray-worker-tickets',
        last_report_status: 'ready',
      })
      const dispatchCount = (rawDb.prepare('SELECT COUNT(*) AS count FROM work_item_dispatch').get() as { count: number }).count
      expect(dispatchCount).toBe(0)
      const version = (rawDb.prepare('PRAGMA user_version').get() as { user_version: number }).user_version
      expect(version).toBe(14)
    } finally {
      rawDb.close()
    }

    const reopened = new WorkItemStore(dbPath)
    try {
      expect(reopened.findItemById('tkt_proj_alpha')?.state).toBe('ready')
      expect(reopened.findItemById('tkt_proj_beta')?.state).toBe('failed')
    } finally {
      reopened.close()
    }
  })
})
