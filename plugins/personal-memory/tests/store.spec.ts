import { DatabaseSync } from 'node:sqlite'
import { chmod, link, mkdir, mkdtemp, rm, stat, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { withPreferenceMemoryPromotionCancellationDigest } from '@dsh-ray/assistant-growth-contract'
import {
  detectConflictClusters,
  hashMemoryProposalIntent,
  hashMemoryMutation,
  memoryOwnerNamespaceKey,
  memoryPrincipalDigest,
  MemoryStore,
  MemoryStoreError,
  missingPolicyProposalId,
  raySelfHeadlessNamespace,
} from '../src/store.ts'
import { openMemoryDatabase } from '../src/sqlite.ts'
import type {
  MemoryEntryInput, MemoryIdentity, MemoryOwnerNamespace, MemoryProposalInput,
} from '../src/types.ts'

const temporaryRoots: string[] = []

async function temporaryPath(name = 'memory.sqlite') {
  const root = await mkdtemp(join(tmpdir(), 'personal-memory-store-'))
  temporaryRoots.push(root)
  return join(root, 'private', name)
}

afterEach(async () => {
  vi.restoreAllMocks()
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const userGlobal: MemoryIdentity = { owner: 'user', scope: 'user-global' }
const userWorkspace: MemoryIdentity = {
  owner: 'user',
  scope: 'workspace',
  workspace: '/work/alpha',
}
const agentGlobal: MemoryIdentity = {
  owner: 'agent',
  scope: 'user-global',
  agentPreset: 'primary',
}
const agentWorkspace: MemoryIdentity = {
  owner: 'agent',
  scope: 'workspace',
  workspace: '/work/alpha',
  agentPreset: 'primary',
}
const namespaceA: MemoryOwnerNamespace = {
  mode: 'delivery',
  principalDigest: 'a'.repeat(64),
  principalRecordId: 'principal-a',
  principalVersion: 1,
}
const namespaceB: MemoryOwnerNamespace = {
  mode: 'delivery',
  principalDigest: 'b'.repeat(64),
  principalRecordId: 'principal-b',
  principalVersion: 1,
}

function entry(content: string, overrides: Partial<MemoryEntryInput> = {}): MemoryEntryInput {
  return {
    kind: 'fact',
    content,
    sensitivity: 'private',
    trust: 'user-confirmed',
    confidence: 1,
    provenance: { source: 'user', observedAt: 10_000 },
    ...overrides,
  }
}

describe('personal memory store', () => {
  test('persists, exports, and versions knowledge metadata without collapsing different applicability', async () => {
    const path = await temporaryPath()
    const store = new MemoryStore({ path, now: () => 10_000 })
    const firstEntry = entry('Use the migration journal', { knowledge: { applicability: ['  Atlas v2  '], counterexamples: ['Atlas v1 lacks a journal'], claim: { key: 'atlas.recovery', value: 'journal' } } })
    const first = store.applyApprovedMutation({ op: 'add', namespace: namespaceA, identity: userWorkspace, idempotencyKey: 'knowledge-first', entry: firstEntry })
    expect(first.knowledge?.applicability).toEqual(['Atlas v2'])
    expect(Object.isFrozen(first.knowledge?.applicability)).toBe(true)
    const second = store.applyApprovedMutation({ op: 'add', namespace: namespaceA, identity: userWorkspace, idempotencyKey: 'knowledge-second', entry: entry(first.content, { knowledge: { applicability: ['Atlas v3'] } }) })
    expect(second.contentHash).not.toBe(first.contentHash)
    expect(() => store.normalizeMutation({ op: 'add', identity: userWorkspace, entry: firstEntry }, { namespace: namespaceA })).toThrowError(expect.objectContaining({ code: 'duplicate-content' }))
    const normalized = store.normalizeMutation({ op: 'replace', identity: userWorkspace, id: first.id, expectedVersion: first.version, entry: entry(first.content, { knowledge: { claim: { key: 'atlas.recovery', value: 'snapshot' } } }) }, { namespace: namespaceA })
    const changed = store.applyApprovedMutation({ ...normalized, namespace: namespaceA, idempotencyKey: 'knowledge-replace' })
    expect(changed.version).toBe(2)
    expect(changed.contentHash).not.toBe(first.contentHash)
    expect(store.exportDocument({ namespace: namespaceA, workspace: '/work/alpha', agentPreset: 'primary' })).toMatchObject({ version: 2, records: expect.arrayContaining([expect.objectContaining({ entry: expect.objectContaining({ knowledge: changed.knowledge }) })]) })
    store.close()
    const reopened = new MemoryStore({ path, now: () => 10_000 })
    expect(reopened.get(namespaceA, userWorkspace, first.id)?.knowledge).toEqual(changed.knowledge)
    const hits = reopened.search({ context: { namespace: namespaceA, workspace: '/work/alpha', agentPreset: 'primary' }, query: 'snapshot' })
    expect(hits.map(hit => hit.record.id)).toEqual([first.id])
    reopened.close()
  })

  test.each([
    null, [], { unknown: true }, { applicability: ['x', 'x', 'x', 'x', 'x'] },
    { counterexamples: [''] }, { applicability: ['汉'.repeat(86)] },
    { claim: { key: 'Not Canonical', value: 'x' } }, { claim: { key: 'valid', value: '' } },
    { claim: { key: 'valid', value: 'x', authority: 'approved' } },
  ])('rejects invalid knowledge before creating a mutation (%j)', async knowledge => {
    const store = new MemoryStore({ path: await temporaryPath() })
    expect(() => store.normalizeMutation({ op: 'add', identity: userGlobal, entry: entry('bounded', { knowledge: knowledge as never }) }, { namespace: namespaceA })).toThrowError(expect.objectContaining({ code: 'invalid-entry' }))
    expect(store.list(namespaceA, userGlobal)).toEqual([])
    store.close()
  })

  test('charges knowledge metadata to the existing content byte budget', async () => {
    const store = new MemoryStore({ path: await temporaryPath(), maxContentBytes: 128 })
    expect(() => store.applyApprovedMutation({ op: 'add', namespace: namespaceA, identity: userGlobal, idempotencyKey: 'oversize', entry: entry('x'.repeat(100), { knowledge: { applicability: ['x'.repeat(100)] } }) })).toThrowError(expect.objectContaining({ code: 'content-too-large' }))
    store.close()
  })

  test('canonicalizes dispatch field order in synthetic conflict fingerprints', () => {
    const canonical = {
      sourceId: 'dsh-ray-personal-memory',
      bindingId: 'binding-owner-dm',
      workspace: '/work/alpha',
      principal: 'owner:lark:123',
    }
    const reordered = {
      principal: canonical.principal,
      workspace: canonical.workspace,
      bindingId: canonical.bindingId,
      sourceId: canonical.sourceId,
    }

    expect(missingPolicyProposalId('memory-proposal', 60_000, reordered))
      .toBe(missingPolicyProposalId('memory-proposal', 60_000, canonical))
  })

  test('creates a private forward-versioned SQLite schema', async () => {
    const path = await temporaryPath()
    const database = openMemoryDatabase(path)

    expect((await stat(join(path, '..'))).mode & 0o777).toBe(0o700)
    expect((await stat(path)).mode & 0o777).toBe(0o600)
    const version = database.prepare('PRAGMA user_version').get() as { user_version: number }
    const tables = database.prepare(`
      SELECT name FROM sqlite_master
      WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
      ORDER BY name
    `).all() as { name: string }[]
    expect(version.user_version).toBe(8)
    expect(tables.map(table => table.name)).toEqual([
      'memory_audit',
      'memory_evidence_anchors',
      'memory_learning_adoptions',
      'memory_promotion_cancellations',
      'memory_promotion_compensations',
      'memory_promotion_results',
      'memory_proposal_intents',
      'memory_proposals',
      'memory_records',
      'memory_tokens',
      'schema_meta',
    ])
    for (const table of ['memory_records', 'memory_proposals', 'memory_proposal_intents', 'memory_audit']) {
      const columns = database.prepare(`PRAGMA table_info(${table})`).all() as Array<{ name: string }>
      expect(columns.map(column => column.name)).not.toContain('owner_generation')
    }
    const recordCols = (database.prepare('PRAGMA table_info(memory_records)').all() as Array<{ name: string }>)
      .map(c => c.name)
    expect(recordCols).toEqual(expect.arrayContaining(['superseded_by', 'superseded_at']))
    const auditCols = (database.prepare('PRAGMA table_info(memory_audit)').all() as Array<{ name: string }>)
      .map(c => c.name)
    expect(auditCols).toEqual(expect.arrayContaining(['previous_record_json', 'consolidation_id', 'actor']))
    const indexes = (database.prepare("SELECT name FROM sqlite_master WHERE type = 'index'").all() as Array<{ name: string }>)
      .map(idx => idx.name)
    expect(indexes).toEqual(expect.arrayContaining(['memory_records_expires', 'memory_audit_consolidation']))
    expect((database.prepare('PRAGMA table_info(memory_promotion_results)').all() as Array<{ name: string }>)
      .map(column => column.name)).toContain('owner_generation')
    expect((database.prepare('PRAGMA table_info(memory_promotion_cancellations)').all() as Array<{ name: string }>)
      .map(column => column.name)).toContain('owner_generation')
    expect((database.prepare('PRAGMA journal_mode').get() as { journal_mode: string }).journal_mode).toBe('wal')
    expect((database.prepare('PRAGMA synchronous').get() as { synchronous: number }).synchronous).toBe(2)
    expect((database.prepare('PRAGMA secure_delete').get() as { secure_delete: number }).secure_delete).toBe(1)
    database.exec("INSERT INTO schema_meta(key, value) VALUES ('sidecar-probe', 'written')")
    expect((await stat(`${path}-wal`)).mode & 0o777).toBe(0o600)
    expect((await stat(`${path}-shm`)).mode & 0o777).toBe(0o600)
    database.close()
  })

  test('migrates v2 records, proposals, intents, and audit receipts into an unclaimable quarantine', async () => {
    const path = await temporaryPath()
    await mkdir(join(path, '..'), { recursive: true })
    const database = new DatabaseSync(path)
    database.exec(`
      CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
      INSERT INTO schema_meta(key, value) VALUES ('schema-version', '1');

      CREATE TABLE memory_records (
        id TEXT PRIMARY KEY,
        owner TEXT NOT NULL CHECK (owner IN ('user', 'agent')),
        scope TEXT NOT NULL CHECK (scope IN ('user-global', 'workspace')),
        workspace TEXT NOT NULL,
        agent_preset TEXT NOT NULL,
        kind TEXT NOT NULL CHECK (kind IN ('fact', 'preference', 'instruction', 'experience')),
        content TEXT NOT NULL,
        content_hash TEXT NOT NULL,
        sensitivity TEXT NOT NULL CHECK (sensitivity IN ('private', 'sensitive')),
        trust TEXT NOT NULL CHECK (trust IN ('user-confirmed', 'agent-observed', 'external')),
        confidence REAL NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
        provenance_json TEXT NOT NULL,
        supersedes TEXT,
        expires_at INTEGER,
        status TEXT NOT NULL CHECK (status IN ('active', 'removed')),
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        version INTEGER NOT NULL CHECK (version >= 1)
      ) STRICT;
      CREATE INDEX memory_records_scope
        ON memory_records(owner, scope, workspace, agent_preset, status, updated_at DESC);
      CREATE INDEX memory_records_hash
        ON memory_records(owner, scope, workspace, agent_preset, content_hash, status);

      CREATE TABLE memory_tokens (
        memory_id TEXT NOT NULL,
        token TEXT NOT NULL,
        weight REAL NOT NULL DEFAULT 1,
        PRIMARY KEY (memory_id, token),
        FOREIGN KEY (memory_id) REFERENCES memory_records(id) ON DELETE CASCADE
      ) STRICT;
      CREATE INDEX memory_tokens_token ON memory_tokens(token, memory_id);

      CREATE TABLE memory_proposals (
        id TEXT PRIMARY KEY,
        policy_proposal_id TEXT NOT NULL UNIQUE,
        idempotency_key TEXT NOT NULL UNIQUE,
        requester TEXT NOT NULL,
        principal TEXT NOT NULL,
        mutation_hash TEXT NOT NULL,
        mutation_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'expired', 'conflicted')),
        expires_at INTEGER NOT NULL,
        result_memory_id TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        version INTEGER NOT NULL DEFAULT 1
      ) STRICT;

      CREATE TABLE memory_audit (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT,
        idempotency_key TEXT NOT NULL UNIQUE,
        mutation_hash TEXT NOT NULL,
        operation TEXT NOT NULL,
        memory_id TEXT NOT NULL,
        result_version INTEGER NOT NULL,
        occurred_at INTEGER NOT NULL
      ) STRICT;

      CREATE TABLE legacy_marker (value TEXT NOT NULL) STRICT;
      INSERT INTO legacy_marker(value) VALUES ('preserved');
      PRAGMA user_version = 1;
    `)

    const mutation = {
      op: 'remove' as const,
      identity: userGlobal,
      id: 'legacy-memory',
      expectedVersion: 1,
    }
    database.prepare(`
      INSERT INTO memory_records(
        id, owner, scope, workspace, agent_preset, kind, content, content_hash,
        sensitivity, trust, confidence, provenance_json, supersedes, expires_at,
        status, created_at, updated_at, version
      ) VALUES (?, 'user', 'user-global', '', '', 'fact', ?, ?, 'private',
        'user-confirmed', 1, ?, NULL, NULL, 'active', 1000, 1000, 1)
    `).run(
      'legacy-memory',
      'preserve me through migration',
      'b47cbade897585feb719c0b5508c17889683d8c75b5e29b9d8778c33f0c5f38d',
      JSON.stringify({ source: 'user', observedAt: 1000 }),
    )
    database.prepare(`
      INSERT INTO memory_proposals(
        id, policy_proposal_id, idempotency_key, requester, principal,
        mutation_hash, mutation_json, status, expires_at, result_memory_id,
        created_at, updated_at, version
      ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, NULL, 1000, 1000, 1)
    `).run(
      'legacy-proposal',
      'legacy-policy-proposal',
      'legacy-idempotency',
      'legacy-requester',
      'legacy-principal',
      hashMemoryMutation(mutation),
      JSON.stringify(mutation),
      100_000,
    )
    database.exec(`
      CREATE INDEX memory_proposals_reconcile
        ON memory_proposals(status, updated_at, id);
      CREATE TABLE memory_proposal_intents (
        id TEXT PRIMARY KEY,
        idempotency_key TEXT NOT NULL UNIQUE,
        requester TEXT NOT NULL,
        principal TEXT NOT NULL,
        mutation_hash TEXT NOT NULL,
        mutation_json TEXT NOT NULL,
        ttl_ms INTEGER NOT NULL CHECK (ttl_ms > 0),
        dispatch_source_id TEXT,
        dispatch_binding_id TEXT,
        dispatch_workspace TEXT,
        dispatch_principal TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      ) STRICT;
      CREATE INDEX memory_proposal_intents_reconcile
        ON memory_proposal_intents(updated_at, id);
      UPDATE schema_meta SET value = '2' WHERE key = 'schema-version';
      PRAGMA user_version = 2;
    `)
    database.prepare(`
      INSERT INTO memory_proposal_intents(
        id, idempotency_key, requester, principal, mutation_hash, mutation_json, ttl_ms,
        dispatch_source_id, dispatch_binding_id, dispatch_workspace, dispatch_principal,
        created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, 60000, NULL, NULL, NULL, NULL, 1000, 1000)
    `).run('legacy-intent', 'legacy-intent-key', 'legacy-requester', 'legacy-principal',
      hashMemoryMutation(mutation), JSON.stringify(mutation))
    database.prepare(`
      INSERT INTO memory_audit(
        idempotency_key, mutation_hash, operation, memory_id, result_version, occurred_at
      ) VALUES (?, ?, 'add', ?, 1, 1000)
    `).run('legacy-audit-key', hashMemoryMutation(mutation), 'legacy-memory')
    database.close()
    await chmod(path, 0o600)

    const store = new MemoryStore({ path, now: () => 2_000 })
    expect(store.get(namespaceA, userGlobal, 'legacy-memory')).toBeUndefined()
    expect(() => store.settleProposal({
      proposalId: 'legacy-proposal',
      policyStatus: 'approved',
      policyVersion: 2,
    })).toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'invalid-identity' }))
    expect(store.list(namespaceA, userGlobal, { includeRemoved: true })).toEqual([])
    expect(store.listProposalIntents(10)).toEqual([])
    store.close()

    const migrated = new DatabaseSync(path)
    expect((migrated.prepare('PRAGMA user_version').get() as { user_version: number }).user_version).toBe(8)
    expect(migrated.prepare('SELECT value FROM schema_meta WHERE key = ?').get('schema-version'))
      .toEqual({ value: '8' })
    expect(migrated.prepare('SELECT value FROM legacy_marker').get()).toEqual({ value: 'preserved' })
    expect(migrated.prepare(`
      SELECT namespace_mode, namespace_key FROM memory_records WHERE id = 'legacy-memory'
    `).get()).toEqual({ namespace_mode: 'legacy-quarantine', namespace_key: 'legacy-v2' })
    expect(migrated.prepare(`
      SELECT namespace_mode, status, version FROM memory_proposals WHERE id = 'legacy-proposal'
    `).get()).toEqual({ namespace_mode: 'legacy-quarantine', status: 'conflicted', version: 2 })
    expect(migrated.prepare(`
      SELECT namespace_mode, namespace_key FROM memory_proposal_intents WHERE id = 'legacy-intent'
    `).get()).toEqual({ namespace_mode: 'legacy-quarantine', namespace_key: 'legacy-v2' })
    expect(migrated.prepare(`
      SELECT namespace_mode, namespace_key FROM memory_audit WHERE idempotency_key = 'legacy-audit-key'
    `).get()).toEqual({ namespace_mode: 'legacy-quarantine', namespace_key: 'legacy-v2' })
    migrated.close()
  })

  test('keeps all four owner and scope combinations isolated', async () => {
    const store = new MemoryStore({ path: await temporaryPath(), now: () => 10_000 })
    const identities = [userGlobal, userWorkspace, agentGlobal, agentWorkspace]
    for (const [index, identity] of identities.entries()) {
      store.applyApprovedMutation({
        op: 'add',
        idempotencyKey: `add-${index}`,
        namespace: namespaceA,
        identity,
        entry: entry(`memory-${index}`),
      })
    }

    for (const [index, identity] of identities.entries()) {
      expect(store.list(namespaceA, identity).map(record => record.content)).toEqual([`memory-${index}`])
    }
    expect(store.list(namespaceA, { ...agentWorkspace, workspace: '/work/beta' })).toEqual([])
    expect(store.list(namespaceA, { ...agentWorkspace, agentPreset: 'secondary' })).toEqual([])
    store.close()
  })

  test('scopes records, duplicate detection, and mutation receipts to exact owner lineage', async () => {
    const store = new MemoryStore({ path: await temporaryPath(), now: () => 10_000 })
    const firstA = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'same-key', namespace: namespaceA, identity: userGlobal, entry: entry('same fact'),
    })
    const firstB = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'same-key', namespace: namespaceB, identity: userGlobal, entry: entry('same fact'),
    })
    const namespaceA3: MemoryOwnerNamespace = { ...namespaceA, principalVersion: 3 }
    const newA = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'same-key', namespace: namespaceA3, identity: userGlobal, entry: entry('same fact'),
    })

    expect(firstA.id).not.toBe(firstB.id)
    expect(newA.id).not.toBe(firstA.id)
    expect(store.get(namespaceA3, userGlobal, firstA.id)).toBeUndefined()
    expect(store.list(namespaceA3, userGlobal).map(record => record.id)).toEqual([newA.id])
    store.close()
  })

  test('keeps the namespace stable across binding generations but rotates on principal version', async () => {
    const store = new MemoryStore({ path: await temporaryPath(), now: () => 10_000 })
    const firstBinding = {
      principalDigest: namespaceA.principalDigest,
      principalRecordId: namespaceA.principalRecordId,
      principalVersion: namespaceA.principalVersion,
      bindingGeneration: 11,
    }
    const afterNewBinding = { ...firstBinding, bindingGeneration: 12 }
    const namespaceFromBinding = (binding: typeof firstBinding): MemoryOwnerNamespace => ({
      mode: 'delivery',
      principalDigest: binding.principalDigest,
      principalRecordId: binding.principalRecordId,
      principalVersion: binding.principalVersion,
    })
    const beforeNew = namespaceFromBinding(firstBinding)
    const afterNew = namespaceFromBinding(afterNewBinding)
    const first = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'binding-generation-independent', namespace: beforeNew,
      identity: userGlobal, entry: entry('survives slash-new'),
    })

    // Binding generation belongs to proposal/promotion fencing and is intentionally
    // absent from MemoryOwnerNamespace, so a new session/binding sees this record.
    expect(afterNewBinding.bindingGeneration).not.toBe(firstBinding.bindingGeneration)
    expect(memoryOwnerNamespaceKey(afterNew)).toBe(memoryOwnerNamespaceKey(beforeNew))
    expect(store.get(afterNew, userGlobal, first.id)?.content).toBe('survives slash-new')
    const renamedPrincipal: MemoryOwnerNamespace = {
      ...afterNew,
      principalDigest: 'f'.repeat(64),
    }
    expect(memoryOwnerNamespaceKey(renamedPrincipal)).toBe(memoryOwnerNamespaceKey(beforeNew))
    expect(store.get(renamedPrincipal, userGlobal, first.id)?.id).toBe(first.id)

    const rotated: MemoryOwnerNamespace = { ...namespaceA, principalVersion: 2 }
    expect(store.get(rotated, userGlobal, first.id)).toBeUndefined()
    expect(store.list(rotated, userGlobal)).toEqual([])
    store.close()
  })

  test('durably tombstones cancellation before submit and rejects changed or delayed work', async () => {
    const store = new MemoryStore({ path: await temporaryPath(), now: () => 10_000 })
    const principal = 'lark/main/tenant/owner'
    const namespace: MemoryOwnerNamespace = {
      mode: 'delivery',
      principalDigest: memoryPrincipalDigest(principal),
      principalRecordId: 'principal-row-owner',
      principalVersion: 4,
    }
    const promotion = {
      promotionId: 'promotion-cancel-before-submit',
      promotionGeneration: 2,
      requestDigest: 'd'.repeat(64),
      scope: { workspace: '/work/alpha', preset: 'primary' },
      ownerGeneration: 9,
    } as const
    const cancellation = withPreferenceMemoryPromotionCancellationDigest({
      contractVersion: 1 as const,
      promotionId: promotion.promotionId,
      promotionGeneration: promotion.promotionGeneration,
      requestDigest: promotion.requestDigest,
      principalLineage: {
        principalRecordId: namespace.principalRecordId,
        principalVersion: namespace.principalVersion,
      },
      ownerGeneration: promotion.ownerGeneration,
      reason: 'forget' as const,
      occurredAt: 9_999,
    })

    expect(store.cancelPromotionBeforeOrAfterSubmit(cancellation).outcome).toBe('cancelled')
    expect(store.cancelPromotionBeforeOrAfterSubmit(cancellation).outcome).toBe('replayed')

    const input = {
      proposalId: 'cancelled-memory-proposal',
      idempotencyKey: 'cancelled-memory-idempotency',
      requester: 'preference-learning',
      principal,
      namespace,
      ttlMs: 60_000,
      notAfter: 70_000,
      promotion,
      mutation: { op: 'add', identity: userWorkspace, entry: entry('must never be proposed') },
    } satisfies MemoryProposalInput & { proposalId: string; notAfter: number }
    expect(store.prepareProposalIntent({ ...input, mutationHash: hashMemoryProposalIntent(input) }))
      .toMatchObject({ kind: 'cancelled', receipt: { outcome: 'replayed' } })
    expect(store.getProposalIntent(input.proposalId)).toBeUndefined()

    const changed = withPreferenceMemoryPromotionCancellationDigest({
      contractVersion: 1 as const,
      promotionId: cancellation.promotionId,
      promotionGeneration: cancellation.promotionGeneration,
      requestDigest: cancellation.requestDigest,
      principalLineage: { ...cancellation.principalLineage, principalVersion: 5 },
      ownerGeneration: cancellation.ownerGeneration,
      reason: cancellation.reason,
      occurredAt: cancellation.occurredAt,
    })
    expect(() => store.cancelPromotionBeforeOrAfterSubmit(changed))
      .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'idempotency-conflict' }))
    store.close()
  })

  test('rejects ambiguous or non-absolute identity scopes', async () => {
    const store = new MemoryStore({ path: await temporaryPath() })
    const invalid: MemoryIdentity[] = [
      { owner: 'agent', scope: 'workspace', workspace: '/work/alpha' },
      { owner: 'user', scope: 'workspace', workspace: 'relative' },
      { owner: 'user', scope: 'user-global', workspace: '/unexpected' },
      { owner: 'agent', scope: 'user-global', agentPreset: '' },
    ]

    for (const identity of invalid) {
      expect(() => store.list(namespaceA, identity))
        .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'invalid-identity' }))
    }
    store.close()
  })

  test('excludes expired and removed records from ordinary reads', async () => {
    let now = 10_000
    const store = new MemoryStore({ path: await temporaryPath(), now: () => now })
    const expiring = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'expiring',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('temporary', { expiresAt: 11_000 }),
    })
    const removed = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'remove-me',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('remove me'),
    })
    store.applyApprovedMutation({
      op: 'remove',
      idempotencyKey: 'remove-me-approved',
      namespace: namespaceA,
      identity: userGlobal,
      id: removed.id,
      expectedVersion: removed.version,
    })
    now = 11_000

    expect(store.get(namespaceA, userGlobal, expiring.id)).toBeUndefined()
    expect(store.get(namespaceA, userGlobal, removed.id)).toBeUndefined()
    expect(store.list(namespaceA, userGlobal)).toEqual([])
    expect(store.list(namespaceA, userGlobal, { includeRemoved: true }).map(record => record.status))
      .toEqual(['removed'])
    store.close()
  })

  test('applies replace with compare-and-set and records supersession', async () => {
    const store = new MemoryStore({ path: await temporaryPath(), now: () => 20_000 })
    const original = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'add-editor',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('Preferred editor is Vim', { kind: 'preference' }),
    })

    const replaced = store.applyApprovedMutation({
      op: 'replace',
      idempotencyKey: 'replace-editor',
      namespace: namespaceA,
      identity: userGlobal,
      id: original.id,
      expectedVersion: original.version,
      entry: entry('Preferred editor is Helix', {
        kind: 'preference',
        supersedes: original.contentHash,
      }),
    })

    expect(replaced).toMatchObject({
      id: original.id,
      content: 'Preferred editor is Helix',
      version: 2,
      supersedes: original.contentHash,
    })
    expect(() => store.applyApprovedMutation({
      op: 'replace',
      idempotencyKey: 'stale-replace',
      namespace: namespaceA,
      identity: userGlobal,
      id: original.id,
      expectedVersion: 1,
      entry: entry('stale'),
    })).toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'version-conflict' }))
    store.close()
  })

  test('replays mutation idempotency without creating duplicate records', async () => {
    const store = new MemoryStore({ path: await temporaryPath(), now: () => 30_000 })
    const mutation = {
      op: 'add' as const,
      idempotencyKey: 'stable-add',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('Stable fact'),
    }

    const created = store.applyApprovedMutation(mutation)
    const replay = store.applyApprovedMutation(mutation)

    expect(replay).toEqual(created)
    expect(store.list(namespaceA, userGlobal)).toHaveLength(1)
    store.close()
  })

  test('rejects oversized content and duplicate active content', async () => {
    const store = new MemoryStore({
      path: await temporaryPath(),
      maxContentBytes: 16,
      now: () => 40_000,
    })
    store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'first',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('same fact'),
    })

    expect(() => store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'duplicate',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('same fact'),
    })).toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'duplicate-content' }))
    expect(() => store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'oversized',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('this content is too large'),
    })).toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'content-too-large' }))
    store.close()
  })

  test('refuses a database created by a newer schema', async () => {
    const path = await temporaryPath()
    await mkdir(join(path, '..'), { recursive: true })
    const database = new DatabaseSync(path)
    database.exec('PRAGMA user_version = 99')
    database.close()
    await chmod(path, 0o600)

    expect(() => new MemoryStore({ path }))
      .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'schema-too-new' }))
  })

  test('rejects unsafe existing database files and sidecars', async () => {
    const publicPath = await temporaryPath('public.sqlite')
    await mkdir(join(publicPath, '..'), { recursive: true })
    await writeFile(publicPath, '')
    await chmod(publicPath, 0o644)
    expect(() => new MemoryStore({ path: publicPath }))
      .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'unsafe-file' }))

    const target = await temporaryPath('target.sqlite')
    await mkdir(join(target, '..'), { recursive: true })
    await writeFile(target, '')
    await chmod(target, 0o600)
    const symbolic = await temporaryPath('symbolic.sqlite')
    await mkdir(join(symbolic, '..'), { recursive: true })
    await symlink(target, symbolic)
    expect(() => new MemoryStore({ path: symbolic }))
      .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'unsafe-file' }))

    const hard = await temporaryPath('hard.sqlite')
    await mkdir(join(hard, '..'), { recursive: true })
    await link(target, hard)
    expect(() => new MemoryStore({ path: target }))
      .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'unsafe-file' }))

    const owned = await temporaryPath('wrong-owner.sqlite')
    await mkdir(join(owned, '..'), { recursive: true })
    await writeFile(owned, '')
    await chmod(owned, 0o600)
    const uid = process.getuid?.()
    if (uid !== undefined) {
      vi.spyOn(process, 'getuid').mockReturnValue(uid + 1)
      expect(() => new MemoryStore({ path: owned }))
        .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'unsafe-file' }))
      vi.restoreAllMocks()
    }

    const sidecarPath = await temporaryPath('sidecar.sqlite')
    await mkdir(join(sidecarPath, '..'), { recursive: true })
    await writeFile(sidecarPath, '')
    await chmod(sidecarPath, 0o600)
    await writeFile(`${sidecarPath}-wal`, '')
    await chmod(`${sidecarPath}-wal`, 0o644)
    expect(() => new MemoryStore({ path: sidecarPath }))
      .toThrowError(expect.objectContaining<Partial<MemoryStoreError>>({ code: 'unsafe-file' }))
  })

  test('migrates a genuine v7 database to v8 preserving records, tokens, foreign keys, and enabling superseded status', async () => {
    const path = await temporaryPath('v7-to-v8.sqlite')
    const store = new MemoryStore({ path, now: () => 50_000 })
    const existing = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'v7-existing',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('Legacy v7 Helix note'),
    })
    store.close()

    // Downgrade the physical schema to exact v7 layout (no superseded_by/superseded_at,
    // CHECK (status IN ('active', 'removed')), no v8 memory_audit columns).
    const v7 = new DatabaseSync(path)
    v7.exec('PRAGMA foreign_keys = OFF; BEGIN IMMEDIATE;')
    v7.exec(`
      ALTER TABLE memory_records RENAME TO memory_records_v8;
      ALTER TABLE memory_tokens RENAME TO memory_tokens_v8;
      ALTER TABLE memory_audit RENAME TO memory_audit_v8;
      CREATE TABLE memory_records (
        id TEXT PRIMARY KEY,
        namespace_mode TEXT NOT NULL, namespace_key TEXT NOT NULL, principal_digest TEXT,
        principal_record_id TEXT, principal_version INTEGER, headless_lineage_id TEXT, headless_lineage_version INTEGER,
        owner TEXT NOT NULL, scope TEXT NOT NULL, workspace TEXT NOT NULL, agent_preset TEXT NOT NULL,
        kind TEXT NOT NULL, content TEXT NOT NULL, content_hash TEXT NOT NULL,
        sensitivity TEXT NOT NULL, trust TEXT NOT NULL, confidence REAL NOT NULL,
        provenance_json TEXT NOT NULL, supersedes TEXT, expires_at INTEGER,
        status TEXT NOT NULL CHECK (status IN ('active', 'removed')),
        created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL, knowledge_json TEXT
      ) STRICT;
      CREATE TABLE memory_tokens (
        memory_id TEXT NOT NULL, token TEXT NOT NULL, weight REAL NOT NULL DEFAULT 1,
        PRIMARY KEY (memory_id, token),
        FOREIGN KEY (memory_id) REFERENCES memory_records(id) ON DELETE CASCADE
      ) STRICT;
      CREATE TABLE memory_audit (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT,
        namespace_mode TEXT NOT NULL, namespace_key TEXT NOT NULL, principal_digest TEXT,
        principal_record_id TEXT, principal_version INTEGER, headless_lineage_id TEXT, headless_lineage_version INTEGER,
        idempotency_key TEXT NOT NULL, mutation_hash TEXT NOT NULL,
        operation TEXT NOT NULL, memory_id TEXT NOT NULL, result_version INTEGER NOT NULL, occurred_at INTEGER NOT NULL
      ) STRICT;
      INSERT INTO memory_records SELECT
        id, namespace_mode, namespace_key, principal_digest, principal_record_id, principal_version,
        headless_lineage_id, headless_lineage_version, owner, scope, workspace, agent_preset,
        kind, content, content_hash, sensitivity, trust, confidence, provenance_json, supersedes, expires_at,
        status, created_at, updated_at, version, knowledge_json
      FROM memory_records_v8;
      INSERT INTO memory_tokens SELECT memory_id, token, weight FROM memory_tokens_v8;
      INSERT INTO memory_audit SELECT
        sequence, namespace_mode, namespace_key, principal_digest, principal_record_id, principal_version,
        headless_lineage_id, headless_lineage_version, idempotency_key, mutation_hash,
        operation, memory_id, result_version, occurred_at
      FROM memory_audit_v8;
      DROP TABLE memory_tokens_v8;
      DROP TABLE memory_records_v8;
      DROP TABLE memory_audit_v8;
      UPDATE schema_meta SET value = '7' WHERE key = 'schema-version';
      PRAGMA user_version = 7;
      COMMIT;
    `)
    v7.close()

    const reopened = new MemoryStore({ path, now: () => 60_000 })
    expect(reopened.get(namespaceA, userGlobal, existing.id)).toEqual(existing)
    expect(reopened.search({ context: { workspace: '/work/alpha', agentPreset: 'primary', namespace: namespaceA }, query: 'Helix' }))
      .toHaveLength(1)
    const newer = reopened.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'v8-supersede',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('Updated v8 Neovim note', { supersedes: existing.id }),
    })
    expect(reopened.get(namespaceA, userGlobal, existing.id)).toBeUndefined()
    const allRows = reopened.list(namespaceA, userGlobal, { includeRemoved: true })
    expect(allRows.find(r => r.id === existing.id)).toMatchObject({
      status: 'superseded',
      supersededBy: newer.id,
      supersededAt: 60_000,
    })
    reopened.close()

    const inspect = new DatabaseSync(path, { readOnly: true })
    expect(inspect.prepare('PRAGMA user_version').get()).toEqual({ user_version: 8 })
    inspect.close()
  })

  test('atomically supersedes referenced active records, deletes tokens, emits remove events, and honors autoSupersedeOnRef=false', async () => {
    const events: Array<{ op: string; id: string; status: string }> = []
    const store = new MemoryStore({ path: await temporaryPath('auto-supersede.sqlite'), now: () => 25_000 })
    store.onRecordChange(event => { events.push({ op: event.op, id: event.record.id, status: event.record.status }) })
    const first = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'sup:1',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('Primary database engine is PostgreSQL'),
    })
    const second = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'sup:2',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('Primary database engine is SQLite', { supersedes: first.contentHash }),
    })
    expect(store.get(namespaceA, userGlobal, first.id)).toBeUndefined()
    expect(store.list(namespaceA, userGlobal).map(r => r.id)).toEqual([second.id])
    expect(store.search({ context: { workspace: '/work/alpha', agentPreset: 'primary', namespace: namespaceA }, query: 'PostgreSQL' }))
      .toEqual([])
    expect(events).toEqual([
      { op: 'add', id: first.id, status: 'active' },
      { op: 'remove', id: first.id, status: 'superseded' },
      { op: 'add', id: second.id, status: 'active' },
    ])
    store.close()

    const passiveStore = new MemoryStore({
      path: await temporaryPath('passive-supersede.sqlite'),
      autoSupersedeOnRef: false,
      now: () => 25_000,
    })
    const a = passiveStore.applyApprovedMutation({
      op: 'add', idempotencyKey: 'p:1', namespace: namespaceA, identity: userGlobal,
      entry: entry('Passive old fact'),
    })
    const b = passiveStore.applyApprovedMutation({
      op: 'add', idempotencyKey: 'p:2', namespace: namespaceA, identity: userGlobal,
      entry: entry('Passive new fact', { supersedes: a.id }),
    })
    expect(passiveStore.list(namespaceA, userGlobal).map(r => r.id).sort()).toEqual([a.id, b.id].sort())
    passiveStore.close()
  })

  test('detectConflictClusters identifies both claim-key and semantic-overlap conflicts', async () => {
    const store = new MemoryStore({ path: await temporaryPath('conflicts.sqlite'), now: () => 30_000 })
    const claimA = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'c:1', namespace: namespaceA, identity: userGlobal,
      entry: entry('Deploy target is staging', { knowledge: { claim: { key: 'deploy.env', value: 'staging' } } }),
    })
    const claimB = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'c:2', namespace: namespaceA, identity: userGlobal,
      entry: entry('Deploy target is production', { knowledge: { claim: { key: 'deploy.env', value: 'production' } } }),
    })
    const semA = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 's:1', namespace: namespaceA, identity: userWorkspace,
      entry: entry('Preferred editor for TypeScript projects is Vim'),
    })
    const semB = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 's:2', namespace: namespaceA, identity: userWorkspace,
      entry: entry('Preferred editor for TypeScript projects is Helix'),
    })
    store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'u:1', namespace: namespaceA, identity: userWorkspace,
      entry: entry('Weekly backup runs every Sunday at midnight'),
    })

    const summary = store.inspectSummary({ workspace: '/work/alpha', agentPreset: 'primary', namespace: namespaceA })
    expect(summary.conflicts.some(c =>
      c.kind === 'claim-key' && c.key === 'deploy.env'
      && c.recordIds.includes(claimA.id) && c.recordIds.includes(claimB.id))).toBe(true)
    expect(summary.conflicts.some(c =>
      c.kind === 'semantic-overlap' && (c.similarity ?? 0) >= 0.45
      && c.recordIds.includes(semA.id) && c.recordIds.includes(semB.id))).toBe(true)
    expect(detectConflictClusters([claimA, claimB]).map(c => c.kind)).toEqual(['claim-key'])
    store.close()
  })

  test('consolidate and rollbackConsolidation execute atomically and restore prior state', async () => {
    const path = await temporaryPath('consolidate.sqlite')
    const store = new MemoryStore({ path, now: () => 40_000 })
    const old1 = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'seed:1', namespace: namespaceA, identity: userWorkspace,
      entry: entry('Preferred editor is Vim'),
    })
    const old2 = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'seed:2', namespace: namespaceA, identity: userWorkspace,
      entry: entry('Preferred editor is Emacs'),
    })

    const res = store.consolidate({
      consolidationId: 'cons-editor-1',
      idempotencyKey: 'cons-editor-key-1',
      actor: 'dreaming',
      reason: 'Merge conflicting editor memories',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: userWorkspace,
        supersedesIds: [old1.id],
        entry: entry('Preferred editor is Helix'),
      }],
      retire: [{
        identity: userWorkspace,
        id: old2.id,
        expectedVersion: old2.version,
        status: 'removed',
      }],
    })
    expect(res.replayed).toBe(false)
    expect(res.upserted).toHaveLength(1)
    expect(res.retired).toHaveLength(1)
    expect(res.supersededIds).toEqual([old1.id])
    expect(store.list(namespaceA, userWorkspace).map(r => r.content)).toEqual(['Preferred editor is Helix'])

    const replay = store.consolidate({
      consolidationId: 'cons-editor-1',
      idempotencyKey: 'cons-editor-key-1',
      actor: 'dreaming',
      reason: 'Merge conflicting editor memories',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: userWorkspace,
        supersedesIds: [old1.id],
        entry: entry('Preferred editor is Helix'),
      }],
      retire: [{
        identity: userWorkspace,
        id: old2.id,
        expectedVersion: old2.version,
        status: 'removed',
      }],
    })
    expect(replay.replayed).toBe(true)
    expect(replay.upserted.map(r => r.id)).toEqual(res.upserted.map(r => r.id))

    const rolledBack = store.rollbackConsolidation('cons-editor-1')
    expect(rolledBack.reverted).toBe(true)
    expect([...rolledBack.restoredIds].sort()).toEqual([old1.id, old2.id].sort())
    expect(store.list(namespaceA, userWorkspace).map(r => r.content).sort())
      .toEqual(['Preferred editor is Emacs', 'Preferred editor is Vim'])
    expect(store.rollbackConsolidation('cons-editor-1')).toEqual({ reverted: false, restoredIds: [] })
    store.close()
  })

  test('sweepMaintenance expires due records, emits remove events, and prunes aged tombstones/proposals', async () => {
    let clock = 100_000
    const path = await temporaryPath('sweep.sqlite')
    const events: string[] = []
    const store = new MemoryStore({ path, now: () => clock })
    store.onRecordChange(event => { events.push(`${event.op}:${event.record.id}:${event.record.status}`) })

    const expiring = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'exp:1', namespace: namespaceA, identity: userGlobal,
      entry: entry('Short-lived memory', { expiresAt: 105_000 }),
    })
    const kept = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'keep:1', namespace: namespaceA, identity: userGlobal,
      entry: entry('Durable memory'),
    })
    const removed = store.applyApprovedMutation({
      op: 'add', idempotencyKey: 'rem:1', namespace: namespaceA, identity: userGlobal,
      entry: entry('To remove early'),
    })
    store.applyApprovedMutation({
      op: 'remove', idempotencyKey: 'rem:2', namespace: namespaceA, identity: userGlobal,
      id: removed.id, expectedVersion: removed.version,
    })

    clock = 106_000
    const firstSweep = store.sweepMaintenance({ tombstoneRetentionMs: 5_000, proposalRetentionMs: 5_000 })
    expect(firstSweep.expiredCount).toBe(1)
    expect(firstSweep.prunedTombstones).toBe(1) // removed at 100_000 < 106_000 - 5_000
    expect(events).toContain(`remove:${expiring.id}:removed`)
    expect(store.list(namespaceA, userGlobal).map(r => r.id)).toEqual([kept.id])

    clock = 112_000
    const secondSweep = store.sweepMaintenance({ tombstoneRetentionMs: 5_000, proposalRetentionMs: 5_000 })
    expect(secondSweep.prunedTombstones).toBe(1) // expired row from 106_000 is now pruned
    store.close()
  })

  test('bridges headless:ray-self visibility to first local single-owner Delivery namespace without leaking to another principal', async () => {
    const store = new MemoryStore({ path: await temporaryPath('ray-self-bridge.sqlite'), now: () => 50_000 })
    const raySelfNs = raySelfHeadlessNamespace()
    const prePaired = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'pre-paired',
      namespace: raySelfNs,
      identity: userGlobal,
      entry: entry('Pre-paired ray-self insight'),
    })

    const ctxA = { workspace: '/work/alpha', agentPreset: 'primary', namespace: namespaceA }
    const ctxB = { workspace: '/work/alpha', agentPreset: 'primary', namespace: namespaceB }

    expect(store.search({ context: ctxA, query: 'insight', includeRaySelf: true }).map(h => h.record.id))
      .toEqual([prePaired.id])
    expect(store.search({ context: ctxB, query: 'insight', includeRaySelf: true })).toEqual([])
    expect(store.search({ context: ctxA, query: 'insight', includeRaySelf: false })).toEqual([])
    store.close()
  })

  test('supersedeByRef isolates across identity scopes and blocks unapproved superseding of sensitive records', async () => {
    const store = new MemoryStore({ path: await temporaryPath('supersede-isolation.sqlite'), now: () => 55_000 })
    const userBeta: MemoryIdentity = { owner: 'user', scope: 'workspace', workspace: '/work/beta' }

    const alphaRecord = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'iso:alpha',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Alpha workspace build target'),
    })
    const globalRecord = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'iso:global',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('User global editor preference'),
    })
    const sensitiveRecord = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'iso:sensitive',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Alpha sensitive token', { sensitivity: 'sensitive' }),
    })

    // Cross-workspace and cross-scope entry.supersedes must not affect other identities.
    store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'iso:beta-add',
      namespace: namespaceA,
      identity: userBeta,
      entry: entry('Beta note referencing alpha', { supersedes: alphaRecord.id }),
    })
    store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'iso:beta-hash',
      namespace: namespaceA,
      identity: userBeta,
      entry: entry('Beta note referencing global hash', { supersedes: globalRecord.contentHash }),
    })
    expect(store.get(namespaceA, userWorkspace, alphaRecord.id)?.status).toBe('active')
    expect(store.get(namespaceA, userGlobal, globalRecord.id)?.status).toBe('active')

    // Default allowSensitiveTargets=false must not supersede sensitive records by id or contentHash.
    store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'iso:sens-id',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Private note citing sensitive id', { supersedes: sensitiveRecord.id }),
    })
    store.applyApprovedMutationWithMeta({
      op: 'add',
      idempotencyKey: 'iso:sens-hash',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Private note citing sensitive hash', { supersedes: sensitiveRecord.contentHash }),
    })
    expect(store.get(namespaceA, userWorkspace, sensitiveRecord.id)?.status).toBe('active')
    expect(store.search({
      context: { workspace: '/work/alpha', agentPreset: 'primary', namespace: namespaceA },
      query: 'token',
    })).toHaveLength(1)

    // Consolidate explicitly rejects entry.supersedes referencing an active sensitive record by id or contentHash.
    expect(() => store.consolidate({
      consolidationId: 'cons-sens-id',
      idempotencyKey: 'cons-sens-id-key',
      actor: 'dreaming',
      reason: 'Attempt supersede sensitive by id',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: userWorkspace,
        entry: entry('Replacement by id', { supersedes: sensitiveRecord.id }),
      }],
    })).toThrowError(expect.objectContaining({ code: 'invalid-entry' }))

    expect(() => store.consolidate({
      consolidationId: 'cons-sens-hash',
      idempotencyKey: 'cons-sens-hash-key',
      actor: 'dreaming',
      reason: 'Attempt supersede sensitive by hash',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: userWorkspace,
        entry: entry('Replacement by hash', { supersedes: sensitiveRecord.contentHash }),
      }],
    })).toThrowError(expect.objectContaining({ code: 'invalid-entry' }))
    expect(store.get(namespaceA, userWorkspace, sensitiveRecord.id)?.status).toBe('active')

    // Explicit allowSensitiveTargets=true (used by owner-approved proposal settlement) is permitted.
    store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'iso:sens-approved',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Owner-approved replacement for sensitive token', { supersedes: sensitiveRecord.id }),
    }, { allowSensitiveTargets: true })
    expect(store.get(namespaceA, userWorkspace, sensitiveRecord.id)).toBeUndefined()
    expect(store.list(namespaceA, userWorkspace, { includeRemoved: true }).find(r => r.id === sensitiveRecord.id)?.status)
      .toBe('superseded')
    store.close()
  })

  test('consolidate supersedesIds isolates across workspace, agentPreset, and scope while superseding same-identity private records', async () => {
    const store = new MemoryStore({ path: await temporaryPath('consolidate-supersedes-ids-isolation.sqlite'), now: () => 60_000 })
    const userBeta: MemoryIdentity = { owner: 'user', scope: 'workspace', workspace: '/work/beta' }
    const agentAlphaGlobal: MemoryIdentity = { owner: 'agent', scope: 'user-global', agentPreset: 'preset-alpha' }
    const agentBetaGlobal: MemoryIdentity = { owner: 'agent', scope: 'user-global', agentPreset: 'preset-beta' }

    const alphaWs = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'cid:alpha-ws',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Alpha workspace toolchain note'),
    })
    const betaWs = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'cid:beta-ws',
      namespace: namespaceA,
      identity: userBeta,
      entry: entry('Beta old toolchain note'),
    })
    const globalRec = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'cid:user-global',
      namespace: namespaceA,
      identity: userGlobal,
      entry: entry('User global coding convention'),
    })
    const presetAlphaRec = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'cid:preset-alpha',
      namespace: namespaceA,
      identity: agentAlphaGlobal,
      entry: entry('Preset alpha agent tactic'),
    })
    const betaSensitive = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'cid:beta-sensitive',
      namespace: namespaceA,
      identity: userBeta,
      entry: entry('Beta sensitive credential note', { sensitivity: 'sensitive' }),
    })

    const wsRes = store.consolidate({
      consolidationId: 'cons-iso-ws',
      idempotencyKey: 'cons-iso-ws-key',
      actor: 'agent-tool',
      reason: 'Consolidate beta workspace memory only',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: userBeta,
        supersedesIds: [alphaWs.id, globalRec.id, presetAlphaRec.id, betaWs.id],
        entry: entry('Beta consolidated toolchain note'),
      }],
    })
    expect(wsRes.supersededIds).toEqual([betaWs.id])
    expect(store.get(namespaceA, userWorkspace, alphaWs.id)?.status).toBe('active')
    expect(store.get(namespaceA, userGlobal, globalRec.id)?.status).toBe('active')
    expect(store.get(namespaceA, agentAlphaGlobal, presetAlphaRec.id)?.status).toBe('active')
    expect(store.get(namespaceA, userBeta, betaWs.id)).toBeUndefined()
    expect(store.search({
      context: { workspace: '/work/alpha', agentPreset: 'preset-alpha', namespace: namespaceA },
      query: 'toolchain',
    }).map(h => h.record.id)).toEqual([alphaWs.id])
    expect(store.search({
      context: { workspace: '/work/alpha', agentPreset: 'preset-alpha', namespace: namespaceA },
      query: 'convention',
    }).map(h => h.record.id)).toEqual([globalRec.id])

    const presetRes = store.consolidate({
      consolidationId: 'cons-iso-preset',
      idempotencyKey: 'cons-iso-preset-key',
      actor: 'agent-tool',
      reason: 'Consolidate preset-beta memory only',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: agentBetaGlobal,
        supersedesIds: [presetAlphaRec.id, globalRec.id],
        entry: entry('Preset beta agent tactic'),
      }],
    })
    expect(presetRes.supersededIds).toEqual([])
    expect(store.get(namespaceA, agentAlphaGlobal, presetAlphaRec.id)?.status).toBe('active')
    expect(store.get(namespaceA, userGlobal, globalRec.id)?.status).toBe('active')
    expect(store.search({
      context: { workspace: '/work/alpha', agentPreset: 'preset-alpha', namespace: namespaceA },
      query: 'tactic',
    }).map(h => h.record.id)).toEqual([presetAlphaRec.id])

    // Same-identity sensitive target must still reject explicitly.
    expect(() => store.consolidate({
      consolidationId: 'cons-iso-sensitive',
      idempotencyKey: 'cons-iso-sensitive-key',
      actor: 'agent-tool',
      reason: 'Attempt superseding same-identity sensitive record',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: userBeta,
        supersedesIds: [betaSensitive.id],
        entry: entry('Should fail on sensitive target'),
      }],
    })).toThrowError(expect.objectContaining({ code: 'invalid-entry' }))
    expect(store.get(namespaceA, userBeta, betaSensitive.id)?.status).toBe('active')
    store.close()
  })

  test('Tier 5: rollbackConsolidation does not create duplicate active records when an identical active memory was added post-consolidation', async () => {
    const dbPath = await temporaryPath('rollback-dedup.sqlite')
    const store = new MemoryStore({ path: dbPath, now: () => 70_000 })

    const recA = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'dedup:a',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('User prefers dark mode always'),
    })
    const recB = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'dedup:b',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('User dislikes bright themes'),
    })

    const cons = store.consolidate({
      consolidationId: 'consol-dedup-1',
      idempotencyKey: 'consol-dedup-1-key',
      actor: 'dreaming',
      reason: 'Consolidate dark mode preferences',
      namespace: namespaceA,
      upserts: [{
        op: 'add',
        identity: userWorkspace,
        supersedesIds: [recA.id, recB.id],
        entry: entry('User strongly prefers dark mode over bright themes'),
      }],
    })
    expect(cons.upserted).toHaveLength(1)
    expect(cons.supersededIds).toEqual([recA.id, recB.id])
    const recC = cons.upserted[0]!

    // Add D with exact same content/scope/identity/namespace as retired A
    const recD = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'dedup:d',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('User prefers dark mode always'),
    })
    expect(recD.id).not.toBe(recA.id)

    const rollback = store.rollbackConsolidation('consol-dedup-1')
    expect(rollback.reverted).toBe(true)
    expect(rollback.restoredIds).toEqual([recB.id])
    expect(store.get(namespaceA, userWorkspace, recC.id)).toBeUndefined()
    expect(store.get(namespaceA, userWorkspace, recB.id)?.status).toBe('active')
    expect(store.get(namespaceA, userWorkspace, recD.id)?.status).toBe('active')

    // Assert directly against SQLite that at most 1 active row exists for recA's contentHash + namespace + identity
    store.close()
    const db = new DatabaseSync(dbPath)
    const activeRows = db.prepare(`
      SELECT id, content, status FROM memory_records
      WHERE content_hash = ? AND namespace_key = ? AND owner = ? AND scope = ? AND workspace = ? AND agent_preset = ?
        AND status = 'active'
    `).all(
      recA.contentHash,
      memoryOwnerNamespaceKey(namespaceA),
      userWorkspace.owner,
      userWorkspace.scope,
      userWorkspace.workspace ?? '',
      userWorkspace.agentPreset ?? '',
    ) as Array<{ id: string; content: string; status: string }>
    db.close()
    expect(activeRows).toHaveLength(1)
    expect(activeRows[0]!.id).toBe(recD.id)
  })

  test('Tier 5: rollbackConsolidation retires in-place replaced record instead of creating duplicate active row when identical memory exists', async () => {
    const dbPath = await temporaryPath('rollback-replace-dedup.sqlite')
    const store = new MemoryStore({ path: dbPath, now: () => 80_000 })

    const recA = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'rdedup:a',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Legacy preference value'),
    })
    store.consolidate({
      consolidationId: 'consol-replace-dedup',
      idempotencyKey: 'consol-replace-dedup-key',
      actor: 'dreaming',
      reason: 'In-place replace',
      namespace: namespaceA,
      upserts: [{
        op: 'replace',
        identity: userWorkspace,
        id: recA.id,
        expectedVersion: recA.version,
        entry: entry('Consolidated preference value'),
      }],
    })
    const recD = store.applyApprovedMutation({
      op: 'add',
      idempotencyKey: 'rdedup:d',
      namespace: namespaceA,
      identity: userWorkspace,
      entry: entry('Legacy preference value'),
    })

    const rollback = store.rollbackConsolidation('consol-replace-dedup')
    expect(rollback.reverted).toBe(true)
    expect(rollback.restoredIds).toEqual([])
    expect(store.get(namespaceA, userWorkspace, recA.id)).toBeUndefined()
    expect(store.get(namespaceA, userWorkspace, recD.id)?.content).toBe('Legacy preference value')

    store.close()
    const db = new DatabaseSync(dbPath)
    const activeRows = db.prepare(`
      SELECT id FROM memory_records
      WHERE content_hash = ? AND namespace_key = ? AND status = 'active'
    `).all(recA.contentHash, memoryOwnerNamespaceKey(namespaceA)) as Array<{ id: string }>
    db.close()
    expect(activeRows).toHaveLength(1)
    expect(activeRows[0]!.id).toBe(recD.id)
  })
})
