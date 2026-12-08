import { chmodSync, closeSync, constants, lstatSync, mkdirSync, openSync, realpathSync } from 'node:fs'
import { dirname, isAbsolute, normalize } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { AutonomousMemorySource, LearningState } from './types.js'

export interface AutonomousLocalJob {
  id: string
  lane: string
  sourceKey: string
  state: LearningState
  payload: AutonomousMemorySource
  consolidationId: string | null
  resultDigest: string | null
  reason: string | null
  createdAt: number
  updatedAt: number
}

interface AutonomousJobRow {
  id: string
  lane: string
  source_key: string
  state: LearningState
  payload_json: string
  consolidation_id: string | null
  result_digest: string | null
  reason: string | null
  created_at: number
  updated_at: number
}

const VALID_STATES: readonly LearningState[] = [
  'pending', 'queued', 'running', 'unknown', 'adopted', 'rejected', 'noop', 'failed', 'superseded',
]

function privateFile(path: string): void {
  const stat = lstatSync(path)
  if (!stat.isFile() || stat.isSymbolicLink() || stat.nlink !== 1 || (stat.mode & 0o077) !== 0
    || (process.getuid?.() !== undefined && stat.uid !== process.getuid?.())) {
    throw new Error('autonomous-local database file is not private')
  }
}

function privatePaths(path: string): void {
  if (!isAbsolute(path) || normalize(path) !== path) {
    throw new Error('autonomous-local database path is not canonical absolute')
  }
  const parent = dirname(path)
  mkdirSync(parent, { recursive: true, mode: 0o700 })
  const dir = lstatSync(parent)
  if (!dir.isDirectory() || dir.isSymbolicLink() || realpathSync(parent) !== parent || (dir.mode & 0o077) !== 0
    || (process.getuid?.() !== undefined && dir.uid !== process.getuid?.())) {
    throw new Error('autonomous-local database parent is not private')
  }
  try {
    lstatSync(path)
  } catch (error) {
    if (!error || typeof error !== 'object' || !('code' in error) || error.code !== 'ENOENT') throw error
    closeSync(openSync(path, constants.O_CREAT | constants.O_EXCL | constants.O_RDWR | constants.O_NOFOLLOW, 0o600))
    chmodSync(path, 0o600)
  }
  privateFile(path)
  for (const suffix of ['-wal', '-shm']) {
    try {
      privateFile(`${path}${suffix}`)
    } catch (error) {
      if (!error || typeof error !== 'object' || !('code' in error) || error.code !== 'ENOENT') throw error
    }
  }
}

export class AutonomousLocalStore {
  readonly #path: string
  #db: DatabaseSync | undefined
  #closed = false

  constructor(path: string) {
    this.#path = path
    this.#open()
  }

  #open(): void {
    if (this.#path !== ':memory:') privatePaths(this.#path)
    const db = new DatabaseSync(this.#path)
    try {
      db.exec('PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000; PRAGMA synchronous=FULL;')
      if (this.#path !== ':memory:') {
        const mode = db.prepare('PRAGMA journal_mode=WAL').get() as { journal_mode: string }
        if (mode.journal_mode.toLowerCase() !== 'wal') {
          throw new Error('WAL mode unavailable for autonomous-local store')
        }
        privatePaths(this.#path)
      }
      const versionRow = db.prepare('PRAGMA user_version').get() as { user_version: number }
      db.exec(`
        BEGIN IMMEDIATE;
        CREATE TABLE IF NOT EXISTS autonomous_cursors (
          lane TEXT NOT NULL,
          feed TEXT NOT NULL,
          cursor_json TEXT NOT NULL,
          sequence INTEGER NOT NULL,
          PRIMARY KEY(lane, feed)
        ) STRICT, WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS autonomous_jobs (
          id TEXT PRIMARY KEY,
          lane TEXT NOT NULL,
          source_key TEXT NOT NULL,
          state TEXT NOT NULL,
          payload_json TEXT NOT NULL,
          consolidation_id TEXT,
          result_digest TEXT,
          reason TEXT,
          created_at INTEGER NOT NULL,
          updated_at INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX IF NOT EXISTS autonomous_jobs_lane_state ON autonomous_jobs(lane, state);
        CREATE INDEX IF NOT EXISTS autonomous_jobs_lane_source ON autonomous_jobs(lane, source_key);
      `)
      if (versionRow.user_version === 0) {
        db.exec('PRAGMA user_version=3;')
      }
      db.exec('COMMIT;')
      const integrity = db.prepare('PRAGMA quick_check').get() as { quick_check: string }
      if (integrity.quick_check !== 'ok') {
        throw new Error('autonomous-local database integrity check failed')
      }
      this.#db = db
      this.#closed = false
    } catch (error) {
      db.close()
      throw error
    }
  }

  #assertOpen(): DatabaseSync {
    if (this.#closed || !this.#db) {
      throw new Error('autonomous-local store is closed')
    }
    return this.#db
  }

  #toJob(row: AutonomousJobRow): AutonomousLocalJob {
    if (!VALID_STATES.includes(row.state)) {
      throw new Error(`corrupt autonomous-local job state: ${String(row.state)}`)
    }
    const payload = JSON.parse(row.payload_json) as AutonomousMemorySource
    return {
      id: row.id,
      lane: row.lane,
      sourceKey: row.source_key,
      state: row.state,
      payload,
      consolidationId: row.consolidation_id,
      resultDigest: row.result_digest,
      reason: row.reason,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    }
  }

  checkpoint(): void {
    const db = this.#assertOpen()
    db.exec('PRAGMA wal_checkpoint(TRUNCATE);')
  }

  closeForReload(): void {
    if (this.#closed || !this.#db) return
    try {
      this.#db.exec('PRAGMA wal_checkpoint(TRUNCATE);')
    } finally {
      this.#closed = true
      this.#db.close()
      this.#db = undefined
    }
  }

  reopen(): void {
    if (!this.#closed && this.#db) return
    this.#open()
  }

  close(): void {
    if (this.#closed || !this.#db) return
    this.#closed = true
    this.#db.close()
    this.#db = undefined
  }

  cursor<T = unknown>(lane: string, feed: string): T | undefined {
    const db = this.#assertOpen()
    const row = db.prepare('SELECT cursor_json FROM autonomous_cursors WHERE lane = ? AND feed = ?').get(lane, feed) as
      | { cursor_json: string }
      | undefined
    if (!row) return undefined
    return JSON.parse(row.cursor_json) as T
  }

  setCursor(lane: string, feed: string, cursor: unknown, sequence: number): void {
    const db = this.#assertOpen()
    db.prepare(`
      INSERT INTO autonomous_cursors (lane, feed, cursor_json, sequence)
      VALUES (?, ?, ?, ?)
      ON CONFLICT(lane, feed) DO UPDATE SET cursor_json = excluded.cursor_json, sequence = excluded.sequence
    `).run(lane, feed, JSON.stringify(cursor), sequence)
  }

  hasJob(id: string): boolean {
    const db = this.#assertOpen()
    const row = db.prepare('SELECT 1 AS ok FROM autonomous_jobs WHERE id = ? LIMIT 1').get(id) as { ok?: number } | undefined
    return row?.ok === 1
  }

  hasSourceKey(lane: string, sourceKey: string): boolean {
    const db = this.#assertOpen()
    const row = db.prepare('SELECT 1 AS ok FROM autonomous_jobs WHERE lane = ? AND source_key = ? LIMIT 1')
      .get(lane, sourceKey) as { ok?: number } | undefined
    return row?.ok === 1
  }

  getJob(id: string): AutonomousLocalJob | undefined {
    const db = this.#assertOpen()
    const row = db.prepare('SELECT * FROM autonomous_jobs WHERE id = ?').get(id) as AutonomousJobRow | undefined
    return row ? this.#toJob(row) : undefined
  }

  stageJob(input: {
    id: string
    lane: string
    sourceKey: string
    payload: AutonomousMemorySource
    maxPending: number
  }): boolean {
    const db = this.#assertOpen()
    db.exec('BEGIN IMMEDIATE')
    try {
      const existingById = db.prepare('SELECT 1 AS ok FROM autonomous_jobs WHERE id = ?').get(input.id) as { ok?: number } | undefined
      if (existingById?.ok === 1) {
        db.exec('COMMIT')
        return true
      }
      const existingBySource = db.prepare('SELECT 1 AS ok FROM autonomous_jobs WHERE lane = ? AND source_key = ? LIMIT 1')
        .get(input.lane, input.sourceKey) as { ok?: number } | undefined
      if (existingBySource?.ok === 1) {
        db.exec('COMMIT')
        return true
      }
      const activeCount = (db.prepare("SELECT COUNT(*) AS count FROM autonomous_jobs WHERE lane = ? AND state IN ('pending', 'queued', 'running')")
        .get(input.lane) as { count: number }).count
      if (activeCount >= input.maxPending) {
        db.exec('COMMIT')
        return false
      }
      const now = Date.now()
      db.prepare(`
        INSERT INTO autonomous_jobs (
          id, lane, source_key, state, payload_json, consolidation_id, result_digest, reason, created_at, updated_at
        ) VALUES (?, ?, ?, 'pending', ?, NULL, NULL, NULL, ?, ?)
      `).run(input.id, input.lane, input.sourceKey, JSON.stringify(input.payload), now, now)
      db.exec('COMMIT')
      return true
    } catch (error) {
      db.exec('ROLLBACK')
      throw error
    }
  }

  pendingJobs(lane: string): AutonomousLocalJob[] {
    const db = this.#assertOpen()
    const rows = db.prepare("SELECT * FROM autonomous_jobs WHERE lane = ? AND state = 'pending' ORDER BY created_at ASC, rowid ASC")
      .all(lane) as unknown as AutonomousJobRow[]
    return rows.map(row => this.#toJob(row))
  }

  claimJob(id: string): boolean {
    const db = this.#assertOpen()
    const now = Date.now()
    const res = db.prepare("UPDATE autonomous_jobs SET state = 'running', updated_at = ? WHERE id = ? AND state = 'pending'")
      .run(now, id)
    return res.changes === 1
  }

  settleJob(
    id: string,
    state: Extract<LearningState, 'adopted' | 'rejected' | 'noop' | 'failed' | 'superseded'>,
    reason: string,
    options?: { consolidationId?: string; resultDigest?: string },
  ): void {
    const db = this.#assertOpen()
    const now = Date.now()
    const cleanReason = reason.normalize('NFC').replaceAll('\0', '').trim().slice(0, 512) || state
    db.prepare(`
      UPDATE autonomous_jobs
      SET state = ?, reason = ?, consolidation_id = ?, result_digest = ?, updated_at = ?
      WHERE id = ?
    `).run(state, cleanReason, options?.consolidationId ?? null, options?.resultDigest ?? null, now, id)
  }

  interruptRunning(lane: string): void {
    const db = this.#assertOpen()
    const now = Date.now()
    db.prepare("UPDATE autonomous_jobs SET state = 'failed', reason = 'interrupted-before-settlement', updated_at = ? WHERE lane = ? AND state = 'running'")
      .run(now, lane)
  }

  counts(lane: string): Record<LearningState, number> {
    const db = this.#assertOpen()
    const counts: Record<LearningState, number> = {
      pending: 0,
      queued: 0,
      running: 0,
      unknown: 0,
      adopted: 0,
      rejected: 0,
      noop: 0,
      failed: 0,
      superseded: 0,
    }
    const rows = db.prepare('SELECT state, COUNT(*) AS count FROM autonomous_jobs WHERE lane = ? GROUP BY state')
      .all(lane) as { state: LearningState; count: number }[]
    for (const row of rows) {
      if (VALID_STATES.includes(row.state)) counts[row.state] = row.count
    }
    return counts
  }

  totalConsumed(lane: string): number {
    const db = this.#assertOpen()
    const row = db.prepare(
      "SELECT COUNT(*) AS count FROM autonomous_jobs WHERE lane = ? AND state IN ('running', 'unknown', 'adopted', 'rejected', 'noop', 'failed')",
    ).get(lane) as { count: number }
    return row.count
  }
}
