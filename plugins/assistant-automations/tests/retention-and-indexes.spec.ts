import { existsSync } from 'node:fs'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import { AutomationArtifactError, AutomationArtifactStore } from '../src/artifacts.ts'
import { AutomationCoordinator, type AutomationRunner } from '../src/coordinator.ts'
import { inspectAutomationRetirementSnapshot } from '../src/operator.ts'
import { automationPerformanceIndexes, openAutomationDatabase } from '../src/sqlite.ts'
import { AutomationStore } from '../src/store.ts'

const roots: string[] = []
const minute = 60_000
const hour = 3_600_000
const day = 86_400_000

afterEach(async () => {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function intervalDefinition(overrides: Record<string, unknown> = {}) {
  return {
    name: 'Periodic scan',
    prompt: 'Scan status.',
    schedule: { kind: 'every', anchorAt: '2026-08-21T10:01:00.000Z', intervalMs: minute },
    workspace: '/work/alpha',
    agentPreset: 'primary',
    provider: 'mock',
    model: 'mock-model',
    allowedTools: [],
    timeoutMs: minute,
    maxOutputTokens: 512,
    maxToolCalls: 0,
    misfire: { kind: 'latest' },
    overlap: 'skip',
    retrySafety: 'never',
    maxRetries: 0,
    principal: 'owner:lark:123',
    ...overrides,
  }
}

describe('assistant-automations performance indexes & retirement schema compatibility', () => {
  test('creates hot-query secondary indexes at schema v18 without breaking retirement snapshot checks', async () => {
    const root = await mkdtemp(join(tmpdir(), 'automations-indexes-'))
    roots.push(root)
    const dbPath = join(root, 'state.sqlite')
    const db = openAutomationDatabase(dbPath)
    try {
      expect(db.prepare('PRAGMA user_version').get()).toEqual({ user_version: 18 })
      const indexes = new Set(
        (db.prepare("SELECT name FROM sqlite_master WHERE type = 'index'").all() as Array<{ name: string }>)
          .map(r => r.name),
      )
      for (const name of Object.keys(automationPerformanceIndexes)) {
        expect(indexes.has(name)).toBe(true)
      }

      const planText = (sql: string, ...args: unknown[]) =>
        (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(args as never[])) as Array<{ detail: string }>)
          .map(r => r.detail)
          .join(' | ')

      expect(planText("SELECT * FROM automation_runs WHERE evidence_status = 'pending' ORDER BY updated_at, id LIMIT 100"))
        .toContain('automation_runs_evidence_pending')
      expect(planText("SELECT * FROM automation_runs WHERE delivery_status = 'pending' ORDER BY created_at, id LIMIT 100"))
        .toContain('automation_runs_delivery_pending')
      expect(planText('SELECT * FROM automation_runs WHERE automation_id = ? ORDER BY created_at DESC, id DESC LIMIT 10', 'auto-1'))
        .toContain('automation_runs_by_automation')
      expect(planText("SELECT * FROM automation_evaluation_outbox WHERE run_id = ? AND status = 'pending'", 'run-1'))
        .toContain('automation_evaluation_by_run')
      expect(planText('SELECT 1 FROM automation_incidents WHERE run_id = ?', 'run-1'))
        .toContain('automation_incidents_by_run')
    } finally {
      db.close()
    }

    // Indexed v18 passes retirement snapshot inspection cleanly
    const indexedSnapshot = inspectAutomationRetirementSnapshot(dbPath)
    expect(indexedSnapshot.schemaVersion).toBe(18)

    // Legacy v18 without optional performance indexes ALSO passes cleanly
    const raw = new DatabaseSync(dbPath)
    try {
      for (const name of Object.keys(automationPerformanceIndexes)) {
        raw.exec(`DROP INDEX IF EXISTS ${name}`)
      }
    } finally {
      raw.close()
    }
    const legacySnapshot = inspectAutomationRetirementSnapshot(dbPath)
    expect(legacySnapshot.schemaVersion).toBe(18)

    // Tampered performance index SQL is rejected fail-closed
    const tampered = new DatabaseSync(dbPath)
    try {
      tampered.exec('CREATE INDEX automation_runs_by_created ON automation_runs(status)')
    } finally {
      tampered.close()
    }
    expect(() => inspectAutomationRetirementSnapshot(dbPath)).toThrowError(
      expect.objectContaining({ code: 'schema-unsupported' }),
    )
  })
})

describe('AutomationArtifactStore.remove', () => {
  test('removes valid occ-*.json artifacts, ignores ENOENT, and rejects invalid refs', async () => {
    const root = await mkdtemp(join(tmpdir(), 'automations-artifacts-remove-'))
    roots.push(root)
    const store = new AutomationArtifactStore({ rootPath: join(root, 'runs'), maxBytes: 4096 })
    const ref = store.write('occ-abc123', { ok: true })
    expect(existsSync(join(root, 'runs', ref))).toBe(true)
    expect(store.remove(ref)).toBe(true)
    expect(existsSync(join(root, 'runs', ref))).toBe(false)
    expect(store.remove(ref)).toBe(false)

    for (const bad of ['../escape.json', 'other.json', 'occ-bad/slash.json', 'occ-ok.txt']) {
      expect(() => store.remove(bad)).toThrow(AutomationArtifactError)
    }
  })
})

describe('Bounded retention for completed scheduled automation runs & artifacts', () => {
  test('prunes old terminal scheduled runs and occ-*.json files while preserving recent, manual, unknown, delivered, and referenced rows', async () => {
    const root = await mkdtemp(join(tmpdir(), 'automations-retention-'))
    roots.push(root)
    let now = Date.parse('2026-08-21T10:00:00.000Z')
    const store = new AutomationStore({ path: join(root, 'state.sqlite'), now: () => now })
    const runsDir = join(root, 'runs')
    const artifacts = new AutomationArtifactStore({ rootPath: runsDir, maxBytes: 64_000 })
    let runOutcome: 'succeeded' | 'unknown' = 'succeeded'
    const runner: AutomationRunner = {
      run: async () => ({
        outcome: runOutcome,
        output: 'ok',
        usage: {},
        quiescent: true,
      }),
    }

    const coordinator = new AutomationCoordinator({
      store,
      artifacts,
      runner,
      ownerId: 'retention-test',
      now: () => now,
      dutyLeaseMs: 30_000,
      taskLeaseMs: 30_000,
      misfireGraceMs: minute,
      maxCatchUp: 10,
      maxConcurrency: 2,
      retainCompletedRunsPerAutomation: 2,
      completedRunMinAgeMs: hour,
      retentionIntervalMs: 600_000,
      retentionBatchLimit: 2,
    })
    coordinator.setOutcomeRecorder({ recordAutomationOutcome: () => {} })
    coordinator.setEvaluationRecorder({ append: () => {} })

    try {
      store.createApproved({
        automationId: 'auto-scan',
        idempotencyKey: 'create-auto-scan',
        definition: intervalDefinition(),
      })

      // Produce 6 scheduled runs spaced 1 minute apart:
      // run #2 is 'unknown' (must be preserved); others are 'succeeded'
      for (let i = 1; i <= 6; i += 1) {
        now += minute
        runOutcome = i === 2 ? 'unknown' : 'succeeded'
        await coordinator.tick()
        await coordinator.whenIdle()
      }
      // Produce 1 manual occurrence/run (must NEVER be pruned)
      store.createManual({ automationId: 'auto-scan', requestId: 'manual-keep', dryRun: false })
      runOutcome = 'succeeded'
      await coordinator.tick()
      await coordinator.whenIdle()

      // Mark run #3 as delivered (enqueued) and run #4 as referenced by an incident -> both must be preserved!
      const allRuns = store.listRuns({ automationId: 'auto-scan', limit: 20 })
      expect(allRuns).toHaveLength(7) // 6 scheduled + 1 manual
      const deliveredRunId = allRuns[2]!.id
      const incidentRunId = allRuns[3]!.id
      const rawDb = new DatabaseSync(join(root, 'state.sqlite'))
      try {
        rawDb.prepare("UPDATE automation_runs SET delivery_status = 'enqueued', delivery_ref = 'outbox-1' WHERE id = ?")
          .run(deliveredRunId)
        rawDb.prepare(`
          INSERT INTO automation_incidents(
            id, automation_id, definition_hash, stage, state, failure_class,
            failure_phase, failure_code, side_effect_state, retryability,
            notification_route_id, lifecycle_generation, presentation_revision,
            alert_status, alert_ref, run_id, opened_at, updated_at, resolved_at, version
          ) VALUES (
            'inc-1', 'auto-scan', 'defhash', 'terminal', 'open', 'execution',
            'execution', 'err', 'none', 'safe', 'route-1', 1, 1,
            'suppressed', NULL, ?, ?, ?, NULL, 1
          )
        `).run(incidentRunId, now, now)
      } finally {
        rawDb.close()
      }

      // Before minAgeMs elapses, pruning removes nothing
      const early = store.pruneCompletedScheduledHistory({
        now: now + 30 * minute,
        retainPerAutomation: 2,
        minAgeMs: hour,
        batchLimit: 100,
      })
      expect(early.prunedOccurrences).toBe(0)

      // Advance clock 2 hours and tick once -> coordinator runs retention with batchLimit=2.
      // Scheduled runs are: #1 (prunable), #2 (unknown - keep), #3 (delivered - keep), #4 (incident - keep),
      // #5 & #6 (newest 2 scheduled -> kept by retainPerAutomation=2).
      // Wait: tick() itself will materialize 1 new scheduled run (#7), making #5 eligible too!
      // Pause automation first so we control exact count during retention sweep.
      const current = store.get('auto-scan')!
      store.changeApproved({
        automationId: 'auto-scan',
        operation: 'pause',
        idempotencyKey: 'pause-auto-scan',
        expectedVersion: current.version,
      })

      now += 2 * hour
      const filesBefore = (await readdir(runsDir)).filter(f => f.startsWith('occ-'))
      expect(filesBefore).toHaveLength(7)

      await coordinator.tick()
      await coordinator.whenIdle()

      // Only scheduled run #1 was eligible (others: #2 unknown, #3 enqueued delivery, #4 incident, #5&#6 retained newest 2, #7 manual)
      const remainingRuns = store.listRuns({ automationId: 'auto-scan', limit: 20 })
      expect(remainingRuns).toHaveLength(6)
      expect(remainingRuns.some(r => r.id === allRuns[0]!.id)).toBe(false)
      expect(remainingRuns.some(r => r.status === 'unknown')).toBe(true)
      expect(remainingRuns.some(r => r.id === deliveredRunId)).toBe(true)
      expect(remainingRuns.some(r => r.id === incidentRunId)).toBe(true)
      const filesAfter = (await readdir(runsDir)).filter(f => f.startsWith('occ-'))
      expect(filesAfter).toHaveLength(6)
      expect(filesAfter).not.toContain(allRuns[0]!.artifactRef)
    } finally {
      await coordinator.stop()
      store.close()
    }
  })

  test('prunes stale unattached system-owner outbox rows only past unattachedOutboxMinAgeMs (RSI coordinator profile)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'automations-rsi-retention-'))
    roots.push(root)
    let now = Date.parse('2026-08-21T10:00:00.000Z')
    const store = new AutomationStore({ path: join(root, 'automations.sqlite'), now: () => now })
    const runsDir = join(root, 'runs')
    const artifacts = new AutomationArtifactStore({ rootPath: runsDir, maxBytes: 64_000 })
    const runner: AutomationRunner = {
      run: async () => ({ outcome: 'succeeded', output: 'ok', usage: {}, quiescent: true }),
    }
    // No outcomeRecorder and no evaluationRecorder attached (mirrors standalone RSI coordinator)
    const coordinator = new AutomationCoordinator({
      store,
      artifacts,
      runner,
      ownerId: 'rsi-coord-test',
      now: () => now,
      dutyLeaseMs: 30_000,
      taskLeaseMs: 30_000,
      misfireGraceMs: minute,
      maxCatchUp: 10,
      maxConcurrency: 1,
      retainCompletedRunsPerAutomation: 1,
      completedRunMinAgeMs: hour,
      unattachedOutboxMinAgeMs: day,
      retentionIntervalMs: 600_000,
      retentionBatchLimit: 10,
    })

    try {
      store.reconcileSystemOwned({
        owner: 'plugin-control-plane-adoption-coordinator',
        automationId: 'adoption-coord',
        idempotencyKey: 'sys-create-1',
        definition: intervalDefinition({ name: 'Adoption coordinator' }),
      })

      for (let i = 0; i < 4; i += 1) {
        now += minute
        await coordinator.tick()
        await coordinator.whenIdle()
      }
      const record = store.get('adoption-coord')!
      store.reconcileSystemOwned({
        owner: 'plugin-control-plane-adoption-coordinator',
        automationId: 'adoption-coord',
        idempotencyKey: 'sys-pause-1',
        desiredStatus: 'paused',
        definition: record.definition,
      })
      expect(store.listRuns({ automationId: 'adoption-coord', limit: 10 })).toHaveLength(4)
      expect(store.listPendingEvidence(10)).toHaveLength(4)
      expect(store.listPendingEvaluations(10)).toHaveLength(4)

      // After 2 hours (< 24h unattachedOutboxMinAgeMs), pending evidence/eval rows are NOT pruned
      now += 2 * hour
      await coordinator.tick()
      expect(store.listRuns({ automationId: 'adoption-coord', limit: 10 })).toHaveLength(4)

      // After > 24h, stale unattached system-owner rows beyond retain=1 ARE pruned along with their occ-*.json files
      now += 25 * hour
      await coordinator.tick()
      expect(store.listRuns({ automationId: 'adoption-coord', limit: 10 })).toHaveLength(1)
      const files = (await readdir(runsDir)).filter(f => f.startsWith('occ-'))
      expect(files).toHaveLength(1)
    } finally {
      await coordinator.stop()
      store.close()
    }
  })

  test('does not delete >24h pending system-owner evidence/evaluations on boot tick #0 before startup grace period elapses', async () => {
    const root = await mkdtemp(join(tmpdir(), 'automations-boot-grace-'))
    roots.push(root)
    let now = Date.parse('2026-08-21T10:00:00.000Z')
    const store = new AutomationStore({ path: join(root, 'state.sqlite'), now: () => now })
    const runsDir = join(root, 'runs')
    const artifacts = new AutomationArtifactStore({ rootPath: runsDir, maxBytes: 64_000 })
    const runner: AutomationRunner = {
      run: async () => ({ outcome: 'succeeded', output: 'ok', usage: {}, quiescent: true }),
    }
    const seedCoord = new AutomationCoordinator({
      store,
      artifacts,
      runner,
      ownerId: 'seed-worker',
      now: () => now,
      dutyLeaseMs: 30_000,
      taskLeaseMs: 30_000,
      misfireGraceMs: minute,
      maxCatchUp: 10,
      maxConcurrency: 1,
      retentionIntervalMs: 0,
    })

    try {
      store.reconcileSystemOwned({
        owner: 'assistant-growth-usage',
        automationId: 'usage-boot-grace',
        idempotencyKey: 'sys-boot-1',
        definition: intervalDefinition({ name: 'Usage scan' }),
      })
      for (let i = 0; i < 3; i += 1) {
        now += minute
        await seedCoord.tick()
        await seedCoord.whenIdle()
      }
      const rec = store.get('usage-boot-grace')!
      store.reconcileSystemOwned({
        owner: 'assistant-growth-usage',
        automationId: 'usage-boot-grace',
        idempotencyKey: 'sys-boot-pause',
        desiredStatus: 'paused',
        definition: rec.definition,
      })
      await seedCoord.stop()

      // Simulate restart after 48h downtime: boot coordinator starts BEFORE personal-memory / evaluation attach.
      now += 48 * hour
      const bootCoord = new AutomationCoordinator({
        store,
        artifacts,
        runner,
        ownerId: 'boot-worker',
        now: () => now,
        dutyLeaseMs: 30_000,
        taskLeaseMs: 30_000,
        misfireGraceMs: minute,
        maxCatchUp: 10,
        maxConcurrency: 1,
        retainCompletedRunsPerAutomation: 1,
        completedRunMinAgeMs: hour,
        unattachedOutboxMinAgeMs: day,
        retentionIntervalMs: 600_000,
        retentionBatchLimit: 10,
      })
      try {
        // First boot tick MUST preserve pending unrecorded rows during the 60s startup grace window
        await bootCoord.tick()
        expect(store.listRuns({ automationId: 'usage-boot-grace', limit: 10 })).toHaveLength(3)
        expect(store.listPendingEvidence(10)).toHaveLength(3)
        expect(store.listPendingEvaluations(10)).toHaveLength(3)

        // Sibling plugins attach 5s later -> pending evidence & evaluations are recorded instead of lost
        now += 5_000
        let recordedEvidence = 0
        let recordedEvals = 0
        bootCoord.setOutcomeRecorder({ recordAutomationOutcome: () => { recordedEvidence += 1 } })
        bootCoord.setEvaluationRecorder({ append: () => { recordedEvals += 1 } })
        await bootCoord.tick()
        await bootCoord.whenIdle()
        expect(recordedEvidence).toBe(3)
        expect(recordedEvals).toBe(3)
      } finally {
        await bootCoord.stop()
      }
    } finally {
      store.close()
    }
  })

  test('rotates bounded scan cursor past a wall of unprunable enqueued rows to prune older eligible runs without stalling', async () => {
    const root = await mkdtemp(join(tmpdir(), 'automations-cursor-wall-'))
    roots.push(root)
    let now = Date.parse('2026-08-21T10:00:00.000Z')
    const store = new AutomationStore({ path: join(root, 'state.sqlite'), now: () => now })
    const runsDir = join(root, 'runs')
    const artifacts = new AutomationArtifactStore({ rootPath: runsDir, maxBytes: 64_000 })
    const runner: AutomationRunner = {
      run: async () => ({ outcome: 'succeeded', output: 'ok', usage: {}, quiescent: true }),
    }
    const coordinator = new AutomationCoordinator({
      store,
      artifacts,
      runner,
      ownerId: 'cursor-worker',
      now: () => now,
      dutyLeaseMs: 30_000,
      taskLeaseMs: 30_000,
      misfireGraceMs: minute,
      maxCatchUp: 10,
      maxConcurrency: 1,
      retentionIntervalMs: 0,
    })
    coordinator.setOutcomeRecorder({ recordAutomationOutcome: () => {} })
    coordinator.setEvaluationRecorder({ append: () => {} })

    try {
      store.createApproved({
        automationId: 'auto-wall',
        idempotencyKey: 'create-auto-wall',
        definition: intervalDefinition(),
      })
      // Create 10 runs: oldest 3 are prunable, next 5 are unprunable ('enqueued'), newest 2 retained.
      for (let i = 0; i < 10; i += 1) {
        now += minute
        await coordinator.tick()
        await coordinator.whenIdle()
      }
      const runs = store.listRuns({ automationId: 'auto-wall', limit: 20 })
      expect(runs).toHaveLength(10)
      // runs is ordered newest-first or oldest-first? Sort by createdAt ASC to be explicit.
      const ordered = [...runs].sort((a, b) => a.createdAt - b.createdAt)
      const wallIds = ordered.slice(3, 8).map(r => r.id)
      const rawDb = new DatabaseSync(join(root, 'state.sqlite'))
      try {
        for (const id of wallIds) {
          rawDb.prepare("UPDATE automation_runs SET delivery_status = 'enqueued', delivery_ref = 'outbox' WHERE id = ?").run(id)
        }
      } finally {
        rawDb.close()
      }
      const rec = store.get('auto-wall')!
      store.changeApproved({
        automationId: 'auto-wall',
        operation: 'pause',
        idempotencyKey: 'pause-wall',
        expectedVersion: rec.version,
      })

      now += 2 * hour
      // Bounded scan of 3 occurrences per sweep:
      // Sweep 1 inspects top 3 below boundary (all 3 are in the 5-row enqueued wall) -> prunes 0, advances cursor!
      const s1 = store.pruneCompletedScheduledHistory({
        now,
        retainPerAutomation: 2,
        minAgeMs: hour,
        batchLimit: 10,
        maxScanPerAutomation: 3,
      })
      expect(s1.prunedOccurrences).toBe(0)
      expect(s1.nextCursors.has('auto-wall')).toBe(true)

      // Sweep 2 continues from cursor (2 more wall rows + 1 oldest prunable row) -> prunes 1, advances cursor!
      const s2 = store.pruneCompletedScheduledHistory({
        now,
        retainPerAutomation: 2,
        minAgeMs: hour,
        batchLimit: 10,
        maxScanPerAutomation: 3,
        cursors: s1.nextCursors,
      })
      expect(s2.prunedOccurrences).toBe(1)
      expect(s2.nextCursors.has('auto-wall')).toBe(true)

      // Sweep 3 continues to bottom -> prunes remaining 2 oldest rows and resets cursor (hit end)!
      const s3 = store.pruneCompletedScheduledHistory({
        now,
        retainPerAutomation: 2,
        minAgeMs: hour,
        batchLimit: 10,
        maxScanPerAutomation: 3,
        cursors: s2.nextCursors,
      })
      expect(s3.prunedOccurrences).toBe(2)
      expect(s3.nextCursors.has('auto-wall')).toBe(false)
      expect(store.listRuns({ automationId: 'auto-wall', limit: 20 })).toHaveLength(7) // 5 wall + 2 retained
    } finally {
      await coordinator.stop()
      store.close()
    }
  })
})
