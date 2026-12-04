import { accessSync, constants, existsSync } from 'node:fs'
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import { mountAgentLoopTestDependencies } from '../plugins/assistant-delivery/node_modules/@deepseek-ai/dsh-agent-loop-testkit/lib/index.js'
import TypertRegistry from '@deepseek-ai/dsh-typert-registry'
import { AssistantDeliveryService } from '@dsh-ray/assistant-delivery'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { PersonalWikiService } from '@dsh-ray/personal-wiki'
import { AcceptanceStore } from '../plugins/assistant-verifier/src/store.ts'
import {
  clearLinuxBwrapUsernsProbeCacheForTests,
  installRayHostKernelIsolation,
  probeLinuxBwrapUsernsSync,
  resolveHostIsolationScope,
  resolveSandboxCacheDirs,
  resolveUnifiedDenyPaths,
  wrapHostArgvWithOsIsolation,
} from '../plugins/assistant-isolation/lib/index.js'
import { RayCognitiveLoopRuntime } from '../plugins/assistant-proactive/src/ray-cognitive-loop.ts'
import { renderLarkMessage } from '../plugins/lark-channel/src/sdk.ts'
import { inspectSetupDoctor } from '../plugins/owner-console/src/doctor-repair.ts'
import { CodingToolProber } from '../plugins/owner-console/src/probes.ts'
import { RayEpisodicRuntime } from '../plugins/personal-memory/src/ray-episodic-runtime.ts'
import { RayStatefulHotplugService } from '../plugins/plugin-control-plane/lib/index.js'
import { collectLiveDoctorReport, formatLiveDoctorReport } from '../packages/cli/src/doctor-live.ts'
import { execFileSync } from 'node:child_process'
import { parse } from 'yaml'
import { afterEach, describe, expect, test } from 'vitest'

const tempRoots: string[] = []
const contexts: Context[] = []
const disposables: Array<{ dispose(): void }> = []

afterEach(async () => {
  clearLinuxBwrapUsernsProbeCacheForTests()
  for (const item of disposables.splice(0).reverse()) {
    try { item.dispose() } catch {}
  }
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(tempRoots.splice(0).map(dir => rm(dir, { recursive: true, force: true })))
})

function bwrapFixtureParent(): string {
  const value = tmpdir()
  if (process.platform === 'linux' && (value === '/tmp' || value.startsWith('/tmp/'))) {
    try {
      accessSync('/var/tmp', constants.W_OK | constants.X_OK)
      return '/var/tmp'
    } catch {
      return value
    }
  }
  return value
}

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await realpath(await mkdtemp(join(bwrapFixtureParent(), prefix)))
  await chmod(dir, 0o700)
  tempRoots.push(dir)
  return dir
}

function linuxBwrapReady(): boolean {
  if (process.platform !== 'linux') return false
  try {
    accessSync('/usr/bin/bwrap', constants.X_OK)
    return probeLinuxBwrapUsernsSync('/usr/bin/bwrap').available
  } catch {
    return false
  }
}

function seedV035PolicyDbV7(dbPath: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`
      PRAGMA journal_mode = DELETE;
      CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
      CREATE TABLE budget_periods (
        scope TEXT NOT NULL, metric TEXT NOT NULL, period_start INTEGER NOT NULL, period_ms INTEGER NOT NULL,
        limit_amount REAL NOT NULL CHECK (limit_amount > 0),
        reserved_amount REAL NOT NULL DEFAULT 0 CHECK (reserved_amount >= 0),
        spent_amount REAL NOT NULL DEFAULT 0 CHECK (spent_amount >= 0),
        version INTEGER NOT NULL DEFAULT 1,
        PRIMARY KEY (scope, metric, period_start, period_ms)
      ) STRICT;
      CREATE TABLE budget_reservations (
        id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE, scope TEXT NOT NULL, metric TEXT NOT NULL,
        period_start INTEGER NOT NULL, period_ms INTEGER NOT NULL, amount REAL NOT NULL CHECK (amount > 0),
        actual_amount REAL, status TEXT NOT NULL CHECK (status IN ('reserved', 'finalized', 'released')),
        created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1
      ) STRICT;
      CREATE TABLE emergency_state (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
        reason TEXT NOT NULL, actor TEXT NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL
      ) STRICT;
      CREATE TABLE approval_proposals (
        id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE, requester TEXT NOT NULL, principal TEXT NOT NULL,
        action TEXT NOT NULL, resource_kind TEXT NOT NULL, resource_id TEXT NOT NULL, diff_hash TEXT NOT NULL,
        diff_text TEXT, summary TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'expired')),
        created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, decided_at INTEGER, decided_by TEXT, decision_reason TEXT,
        version INTEGER NOT NULL DEFAULT 1
      ) STRICT;
      CREATE TABLE approval_dispatches (
        proposal_id TEXT PRIMARY KEY, route_version INTEGER NOT NULL, source_id TEXT NOT NULL, binding_id TEXT NOT NULL,
        binding_version INTEGER, binding_generation INTEGER, workspace TEXT NOT NULL, principal TEXT NOT NULL,
        principal_record_id TEXT, principal_version INTEGER, state TEXT NOT NULL, payload_hash TEXT NOT NULL,
        created_at INTEGER NOT NULL, enqueued_at INTEGER, version INTEGER NOT NULL DEFAULT 1, proposal_version INTEGER NOT NULL
      ) STRICT;
      CREATE TABLE approval_idempotency_tombstones (
        idempotency_key TEXT PRIMARY KEY, not_after INTEGER NOT NULL, abandoned_at INTEGER NOT NULL, intent_hash TEXT NOT NULL
      ) STRICT;
      CREATE TABLE audit_events (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, occurred_at INTEGER NOT NULL,
        actor TEXT NOT NULL, action TEXT NOT NULL, resource_kind TEXT NOT NULL, resource_hash TEXT NOT NULL,
        outcome TEXT NOT NULL, reason_code TEXT NOT NULL, details_json TEXT NOT NULL
      ) STRICT;
      CREATE TABLE policy_leases (
        lease_id TEXT PRIMARY KEY, uses INTEGER NOT NULL DEFAULT 0, revoked INTEGER NOT NULL DEFAULT 0,
        revoked_at INTEGER, revoked_by TEXT, revocation_reason TEXT, updated_at INTEGER NOT NULL
      ) STRICT;
      CREATE TABLE policy_commit_heads (scope_key TEXT PRIMARY KEY, commit_digest TEXT NOT NULL, updated_at INTEGER NOT NULL) STRICT;
      CREATE TABLE policy_idempotency_bindings (
        idempotency_key TEXT PRIMARY KEY, intent_hash TEXT NOT NULL, commit_digest TEXT, predecessor_digest TEXT,
        lease_id TEXT, rule_id TEXT, outcome TEXT NOT NULL, reason_code TEXT NOT NULL, budget_id TEXT,
        budget_amount REAL, budget_principal TEXT, created_at INTEGER NOT NULL
      ) STRICT;
      INSERT INTO schema_meta(key, value) VALUES ('schema-version', '7');
      INSERT INTO approval_proposals(
        id, idempotency_key, requester, principal, action, resource_kind, resource_id, diff_hash, diff_text, summary, status, created_at, expires_at, decided_at, decided_by, decision_reason, version
      ) VALUES (
        'prop-legacy-1', 'idem-legacy-1', 'session:sess-v035', 'owner:local', 'wiki.upsert', 'wiki', 'page-1',
        '${'a'.repeat(64)}', NULL, 'Legacy v0.3.5 wiki proposal', 'approved', 1000, 9999999999999, 1001, 'owner:local', 'ok', 1
      );
      INSERT INTO audit_events(event_id, occurred_at, actor, action, resource_kind, resource_hash, outcome, reason_code, details_json)
      VALUES ('evt-legacy-1', 1000, 'owner:local', 'boot', 'system', '${'b'.repeat(64)}', 'allow', 'v0.3.5-seed', '{}');
      PRAGMA user_version = 7;
    `)
  } finally {
    db.close()
  }
}

function seedV035EpisodesDb(dbPath: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`
      PRAGMA journal_mode = DELETE;
      CREATE TABLE ray_episodes (
        episode_id TEXT PRIMARY KEY, title TEXT NOT NULL, topic_keywords TEXT NOT NULL, channels_json TEXT NOT NULL,
        session_ids_json TEXT NOT NULL, ticket_id TEXT, turn_count INTEGER NOT NULL DEFAULT 0,
        char_count INTEGER NOT NULL DEFAULT 0, first_turn_id TEXT, last_turn_id TEXT,
        preview_text TEXT NOT NULL DEFAULT '', started_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, closed_at INTEGER
      );
      CREATE TABLE ray_episode_turns (
        turn_id TEXT PRIMARY KEY, episode_id TEXT NOT NULL, session_id TEXT NOT NULL, channel TEXT NOT NULL,
        turn_number INTEGER NOT NULL, seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL,
        role TEXT NOT NULL CHECK(role IN ('user', 'assistant')), text TEXT NOT NULL, ticket_id TEXT, created_at INTEGER NOT NULL
      );
      INSERT INTO ray_episodes(
        episode_id, title, topic_keywords, channels_json, session_ids_json, turn_count, char_count, preview_text, started_at, updated_at
      ) VALUES ('ep-legacy-1', 'Legacy v0.3.5 Episode', '["legacy","sentinel"]', '["lark"]', '["sess-v035"]', 1, 42, 'LegacyOwnerFact-v035-sentinel', 1000, 1000);
      INSERT INTO ray_episode_turns(
        turn_id, episode_id, session_id, channel, turn_number, seq_start, seq_end, role, text, created_at
      ) VALUES ('turn-legacy-1', 'ep-legacy-1', 'sess-v035', 'lark', 1, 1, 2, 'user', 'LegacyOwnerFact-v035-sentinel port 26379', 1000);
    `)
  } finally {
    db.close()
  }
}

function seedV035TicketsDb(dbPath: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`
      PRAGMA journal_mode = DELETE;
      CREATE TABLE ray_tickets (
        ticket_id TEXT PRIMARY KEY, session_id TEXT NOT NULL UNIQUE, title TEXT NOT NULL, objective TEXT NOT NULL,
        scope_summary TEXT NOT NULL, status TEXT NOT NULL, source_binding_id TEXT, source_channel TEXT,
        source_account TEXT, source_chat TEXT, principal_id TEXT NOT NULL, workspace TEXT NOT NULL,
        agent_preset TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, reasoning_effort TEXT,
        token_budget INTEGER, used_tokens INTEGER NOT NULL DEFAULT 0, result_summary TEXT,
        handback_reason TEXT, error_message TEXT, narration_text TEXT, narration_sent INTEGER NOT NULL DEFAULT 0,
        front_narrated INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, completed_at INTEGER
      );
      INSERT INTO ray_tickets(
        ticket_id, session_id, title, objective, scope_summary, status, principal_id, workspace, agent_preset, provider, model, created_at, updated_at
      ) VALUES (
        'ticket-legacy-1', 'worker-sess-v035', 'Legacy Worker Ticket', 'Keep legacy state', 'Bounded',
        'completed', 'owner:local', '/tmp/legacy-ws', 'primary', 'deepseek', 'deepseek-chat', 1000, 1001
      );
    `)
  } finally {
    db.close()
  }
}

function seedV035VerificationDb(dbPath: string): void {
  const store = new AcceptanceStore(dbPath)
  store.checkpoint()
  store.close()
  const db = new DatabaseSync(dbPath)
  try {
    db.exec('PRAGMA journal_mode = DELETE;')
  } finally {
    db.close()
  }
}

function seedV035WikiDb(dbPath: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`
      PRAGMA journal_mode = DELETE;
      CREATE TABLE wiki_proposals (
        id TEXT PRIMARY KEY, policy_proposal_id TEXT UNIQUE, idempotency_key TEXT NOT NULL UNIQUE,
        requester TEXT NOT NULL, principal TEXT NOT NULL, request_hash TEXT NOT NULL, write_hash TEXT NOT NULL,
        write_json TEXT NOT NULL, status TEXT NOT NULL, expires_at INTEGER NOT NULL, result_page_id TEXT,
        created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1,
        ttl_ms INTEGER, dispatch_json TEXT
      ) STRICT;
      CREATE TABLE wiki_audit (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT, proposal_id TEXT NOT NULL, write_hash TEXT NOT NULL,
        status TEXT NOT NULL, result_page_id TEXT, occurred_at INTEGER NOT NULL, UNIQUE(proposal_id, status)
      ) STRICT;
      CREATE TABLE wiki_reconcile_cursor (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1), created_at INTEGER NOT NULL, proposal_id TEXT NOT NULL,
        boundary_created_at INTEGER NOT NULL, boundary_proposal_id TEXT NOT NULL
      ) STRICT;
      INSERT INTO wiki_reconcile_cursor(singleton, created_at, proposal_id, boundary_created_at, boundary_proposal_id)
      VALUES (1, -9007199254740991, '', -9007199254740991, '');
      INSERT INTO wiki_proposals(
        id, policy_proposal_id, idempotency_key, requester, principal, request_hash, write_hash, write_json, status, expires_at, result_page_id, created_at, updated_at, version
      ) VALUES (
        'wiki-legacy-1', NULL, 'wiki-idem-legacy-1', 'session:sess-v035', 'owner:local', '${'c'.repeat(64)}', '${'d'.repeat(64)}',
        '{"pageId":"wiki://legacy"}', 'approved', 9999999999999, 'wiki://legacy', 1000, 1001, 1
      );
      PRAGMA user_version = 4;
    `)
  } finally {
    db.close()
  }
}

function seedV035HotplugDb(dbPath: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`
      PRAGMA journal_mode = DELETE;
      CREATE TABLE ray_hotplug_plugins (
        slug TEXT PRIMARY KEY, kind TEXT NOT NULL, active_version TEXT, active_artifact_digest TEXT,
        previous_version TEXT, previous_artifact_digest TEXT, status TEXT NOT NULL, provenance_json TEXT,
        precondition_json TEXT NOT NULL, updated_at INTEGER NOT NULL
      );
      CREATE TABLE ray_hotplug_revisions (
        revision_id TEXT PRIMARY KEY, slug TEXT NOT NULL, version TEXT NOT NULL, kind TEXT NOT NULL,
        entry_file TEXT NOT NULL, source_dir TEXT NOT NULL, artifact_dir TEXT NOT NULL, artifact_digest TEXT NOT NULL,
        verification_digest TEXT, status TEXT NOT NULL, config_json TEXT NOT NULL, precondition_json TEXT NOT NULL,
        rollback_reason TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
      );
      INSERT INTO ray_hotplug_plugins(slug, kind, active_version, active_artifact_digest, status, precondition_json, updated_at)
      VALUES ('legacy-tool', 'tool', '0.1.0', '${'e'.repeat(64)}', 'disabled', '{"requiresRestart":false}', 1000);
    `)
  } finally {
    db.close()
  }
}

function seedV035IdeasDb(dbPath: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`
      PRAGMA journal_mode = DELETE;
      CREATE TABLE ray_ideas (
        idea_id TEXT PRIMARY KEY, source TEXT NOT NULL, title TEXT NOT NULL, summary TEXT NOT NULL,
        topic TEXT NOT NULL, interest_score REAL NOT NULL, owner_value_score REAL NOT NULL,
        combined_score REAL NOT NULL, tier TEXT NOT NULL, status TEXT NOT NULL,
        exploration_note TEXT, mention_count INTEGER NOT NULL DEFAULT 0,
        requires_external_effect INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
      );
      CREATE TABLE ray_candidate_outcomes (
        record_id TEXT PRIMARY KEY, candidate_id TEXT NOT NULL, kind TEXT NOT NULL, root_cause TEXT NOT NULL,
        predicted_impact TEXT NOT NULL, observed_outcome TEXT NOT NULL, supplier TEXT NOT NULL,
        disposition TEXT NOT NULL, created_at INTEGER NOT NULL
      );
      CREATE TABLE ray_reflections (
        reflection_id TEXT PRIMARY KEY, cadence TEXT NOT NULL, summary TEXT NOT NULL,
        tokens_used INTEGER NOT NULL DEFAULT 0, artifact_path TEXT NOT NULL, created_at INTEGER NOT NULL
      );
      INSERT INTO ray_ideas(
        idea_id, source, title, summary, topic, interest_score, owner_value_score, combined_score, tier, status, created_at, updated_at
      ) VALUES (
        'idea-legacy-1', 'conversation', 'Legacy v0.3.5 Idea', 'Remember user workflow', 'workflow', 0.8, 0.9, 0.85, 'silent_explore', 'pooled', 1000, 1000
      );
    `)
  } finally {
    db.close()
  }
}

describe('FH1 upgrade compatibility from existing v0.3.5 ~/.ray & danger-full-access profile', () => {
  test('upgrades v0.3.5 Ray Home and DSH_HOME cleanly without data loss, enables hardening default-ON, handles missing WAL/SHM without locking parents RO, and keeps /permission & doctor working', async () => {
    const root = await makeTempDir('fh1-upgrade-compat-')
    const homeDir = join(root, 'home')
    const rayHome = join(homeDir, '.ray')
    const dshHome = join(homeDir, '.dsh')
    const workspace = join(dshHome, 'assistant-workspace')
    const profileDir = join(dshHome, 'profiles', 'web')
    const sessionsDir = join(dshHome, 'sessions')

    for (const dir of [
      join(rayHome, 'kernel'),
      join(rayHome, 'self'),
      join(rayHome, 'life-stream'),
      join(rayHome, 'episodes'),
      join(rayHome, 'ideas'),
      join(rayHome, 'reflections'),
      join(rayHome, 'plugins', 'sources'),
      join(rayHome, 'plugins', 'artifacts'),
      join(rayHome, 'state', 'assistant-policy'),
      join(rayHome, 'state', 'assistant-verifier'),
      join(rayHome, 'state', 'personal-wiki', 'vault'),
      join(rayHome, 'state', 'assistant-work-items', 'work'),
      workspace,
      profileDir,
      sessionsDir,
    ]) {
      await mkdir(dir, { recursive: true, mode: 0o700 })
    }

    // 1. Seed v0.3.5 Ray Home files (legacy manifest protocol + legacy kernel without extraWritableRoots)
    await writeFile(join(rayHome, 'manifest.json'), JSON.stringify({
      protocol: 'ray-home-manifest/v1',
      rayId: 'ray-v035-sentinel',
      schemaVersion: 1,
      createdAt: 1000,
      updatedAt: 1000,
      artifacts: {},
      databases: { 'legacy/db': join(rayHome, 'state', 'assistant-policy', 'policy.sqlite') },
      credentialHandles: ['deepseek-official'],
      capabilities: { 'skill:legacy': { id: 'skill:legacy', active: true, version: '0.3.5' } },
    }, null, 2), { mode: 0o600 })

    await writeFile(join(rayHome, 'kernel', 'kernel.json'), JSON.stringify({
      protocol: 'ray-body-kernel/v1',
      version: 1,
      createdAt: 1000,
      updatedAt: 1000,
      fundamentalStance: {
        strictOwnerPrecedence: true,
        noOwnerHarm: true,
        aspirationsUseFreeEnergyOnly: true,
      },
      energy: {
        dailyTokenCap: 1_000_000,
        freeEnergyRatioBp: 2500,
        maxBackgroundConcurrency: 4,
      },
      externalSideEffectsRequireAuthorization: true,
      independentVerifierRequired: true,
      rollbackEnabled: true,
    }, null, 2), { mode: 0o600 })

    await writeFile(join(rayHome, 'self', 'self-model.json'), JSON.stringify({
      protocol: 'ray-self-model/v1',
      rayId: 'ray-v035-sentinel',
      version: 7,
      name: '小鳐',
      aliases: ['Ray'],
      selfSummary: 'Evolved v0.3.5 persona preserved across upgrade.',
      persona: 'calm',
      values: ['honesty'],
      ideals: [{ id: 'ideal-1', statement: 'Grow faithfully', createdAt: 1000 }],
      stageGoals: [{ id: 'goal-1', title: 'Preserve continuity', status: 'active', createdAt: 1000 }],
      interests: [{ id: 'int-1', topic: 'Systems', weight: 0.9, lastActiveAt: 1000, source: 'conversation' }],
      createdAt: 1000,
      updatedAt: 1000,
    }, null, 2), { mode: 0o600 })

    await writeFile(join(rayHome, 'self', 'autobiography.jsonl'), `${JSON.stringify({
      entryId: 'boot-v035-1',
      timestamp: 1000,
      kind: 'bootstrap',
      summary: 'Born in v0.3.5',
      reason: 'Initial awakening',
    })}\n`, { mode: 0o600 })

    await writeFile(join(rayHome, 'life-stream', 'turns.jsonl'), `${JSON.stringify({
      turnId: 'turn-legacy-1',
      episodeId: 'ep-legacy-1',
      sessionId: 'sess-v035',
      channel: 'lark',
      turnNumber: 1,
      seqStart: 1,
      seqEnd: 2,
      role: 'user',
      text: 'LegacyOwnerFact-v035-sentinel port 26379',
      createdAt: 1000,
    })}\n`, { mode: 0o600 })

    // Seed all v0.3.5 SQLite DBs in DELETE mode so ZERO -wal/-shm files exist on disk!
    const policyDbPath = join(rayHome, 'state', 'assistant-policy', 'policy.sqlite')
    const episodesDbPath = join(rayHome, 'episodes', 'episodes.sqlite')
    const ticketsDbPath = join(rayHome, 'state', 'tickets.sqlite')
    const verificationDbPath = join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite')
    const wikiDbPath = join(rayHome, 'state', 'personal-wiki', 'state.sqlite')
    const hotplugDbPath = join(rayHome, 'plugins', 'hotplug.sqlite')
    const ideasDbPath = join(rayHome, 'ideas', 'ideas.sqlite')

    seedV035PolicyDbV7(policyDbPath)
    seedV035EpisodesDb(episodesDbPath)
    seedV035TicketsDb(ticketsDbPath)
    seedV035VerificationDb(verificationDbPath)
    seedV035WikiDb(wikiDbPath)
    seedV035HotplugDb(hotplugDbPath)
    seedV035IdeasDb(ideasDbPath)

    for (const dbPath of [policyDbPath, episodesDbPath, ticketsDbPath, verificationDbPath, wikiDbPath, hotplugDbPath, ideasDbPath]) {
      expect(existsSync(`${dbPath}-wal`), `no pre-boot WAL ${dbPath}`).toBe(false)
      expect(existsSync(`${dbPath}-shm`), `no pre-boot SHM ${dbPath}`).toBe(false)
    }

    // Seed $DSH_HOME (v0.3.5 profile & danger-full-access session)
    await writeFile(join(dshHome, '.credentials.yaml'), 'DEEPSEEK_API_KEY: "sk-v035-sentinel"\n', { mode: 0o600 })
    await writeFile(join(profileDir, 'package.json'), JSON.stringify({
      name: 'profile-web',
      dependencies: { '@dsh-ray/personal-assistant': '0.3.5' },
    }, null, 2))
    await writeFile(join(profileDir, 'cordis.patch.yml'), [
      '- id: permission',
      "  name: '@deepseek-ai/dsh-permission-presets'",
      '  config:',
      '    defaultPreset: danger-full-access',
      '- id: dsh-ray-personal-assistant',
      "  name: '@dsh-ray/personal-assistant'",
      '  config:',
      '    assistantPolicy:',
      '      rules: []',
      '      budgets: []',
      '',
    ].join('\n'), { mode: 0o600 })

    const sessionJsonlPath = join(sessionsDir, 'sess-v035.jsonl')
    await writeFile(sessionJsonlPath, [
      JSON.stringify({ type: 'session/header', data: { version: 4, id: 'sess-v035', cwd: workspace } }),
      JSON.stringify({ type: 'permission/preset', data: { preset: 'danger-full-access' } }),
      JSON.stringify({ type: 'sandbox/mode', data: { mode: 'danger-full-access' } }),
      JSON.stringify({ type: 'approval/policy', data: { policy: 'never' } }),
    ].join('\n') + '\n', { mode: 0o600 })

    // 2. Verify missing .sqlite-wal/.sqlite-shm on cleanly closed v0.3.5 DBs do NOT lock ~/.ray or state/* RO in Linux bwrap
    if (linuxBwrapReady()) {
      const denyResult = resolveUnifiedDenyPaths({ rayHome, dshHome, homeDir, platform: 'linux' })
      const cacheDirs = resolveSandboxCacheDirs(rayHome, 'linux')
      const scope = resolveHostIsolationScope(undefined, new Set([() => rayHome]), {
        cwd: workspace,
        denyPaths: denyResult.denyPaths,
        options: { dshHome, homeDir, rayHome },
      })
      const script = [
        'const fs = require("node:fs");',
        'const out = {};',
        `fs.writeFileSync(${JSON.stringify(join(rayHome, 'plugins', 'sources', 'upgraded.js'))}, "ok"); out.sourcesWrite = true;`,
        `fs.writeFileSync(${JSON.stringify(join(workspace, 'ok.txt'))}, "ok"); out.wsWrite = true;`,
        `try { fs.readFileSync(${JSON.stringify(policyDbPath)}, "utf8"); out.polRead = true; } catch (e) { out.polErr = e.code; }`,
        `try { fs.readFileSync(${JSON.stringify(episodesDbPath)}, "utf8"); out.epRead = true; } catch (e) { out.epErr = e.code; }`,
        `try { fs.readFileSync(${JSON.stringify(verificationDbPath)}, "utf8"); out.verRead = true; } catch (e) { out.verErr = e.code; }`,
        `try { fs.readFileSync(${JSON.stringify(wikiDbPath)}, "utf8"); out.wikiRead = true; } catch (e) { out.wikiErr = e.code; }`,
        `try { fs.readFileSync(${JSON.stringify(hotplugDbPath)}, "utf8"); out.hotplugRead = true; } catch (e) { out.hotplugErr = e.code; }`,
        `try { fs.readFileSync(${JSON.stringify(ideasDbPath)}, "utf8"); out.ideasRead = true; } catch (e) { out.ideasErr = e.code; }`,
        'console.log(JSON.stringify(out));',
      ].join('\n')
      const wrapped = wrapHostArgvWithOsIsolation({
        argv: [process.execPath, '-e', script],
        cwd: workspace,
        denyPaths: denyResult.denyPaths,
        writableRoots: scope.writableRoots,
        sandboxCacheDirs: cacheDirs,
        options: { backend: 'linux-native', platform: 'linux', dshHome, homeDir, rayHome },
      })
      try {
        const stdout = execFileSync(wrapped.argv[0]!, wrapped.argv.slice(1), {
          cwd: workspace,
          env: wrapped.env,
          encoding: 'utf8',
          timeout: 15_000,
        })
        const parsed = JSON.parse(stdout) as Record<string, unknown>
        expect(parsed['sourcesWrite']).toBe(true)
        expect(parsed['wsWrite']).toBe(true)
        for (const k of ['polRead', 'epRead', 'verRead', 'wikiRead', 'hotplugRead', 'ideasRead']) {
          expect(parsed[k]).toBeUndefined()
        }
      } finally {
        wrapped.cleanup()
      }
      // Still zero WAL/SHM residue on host after bwrap check before boot
      for (const dbPath of [policyDbPath, episodesDbPath, ticketsDbPath, verificationDbPath, wikiDbPath, hotplugDbPath, ideasDbPath]) {
        expect(existsSync(`${dbPath}-wal`)).toBe(false)
        expect(existsSync(`${dbPath}-shm`)).toBe(false)
      }
    }

    // 3. Boot FH1 services against the seeded v0.3.5 Ray Home + DSH_HOME
    const ctx = new Context()
    contexts.push(ctx)
    ctx.baseUrl = pathToFileURL(`${root}/`).href
    await ctx.plugin(Loader, { baseUrl: import.meta.url })
    await ctx.plugin(TypertRegistry)
    await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })

    let seenWrappedArgv: readonly string[] = []
    ctx.provide('subprocess' as never, {
      spawn(spec: { argv: readonly string[] }) {
        seenWrappedArgv = spec.argv
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
      async spawnTerminal(spec: { argv: readonly string[] }) {
        seenWrappedArgv = spec.argv
        return { done: Promise.resolve({ exitCode: 0, signal: null }) }
      },
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: policyDbPath,
      rayHome,
      toolDefaultEffect: 'allow',
      rules: [],
      proposalMaintenanceIntervalMs: 0,
    })
    const policy = ctx.assistantPolicy
    await policy.raySelf!.whenReady()

    // Hardening is default-ON via installRayHostKernelIsolation even when profile cordis.patch.yml lacked isolation keys
    const disposeIsolation = installRayHostKernelIsolation(ctx, () => policy.rayHomeDir(), { dshHome, homeDir })
    try {
      const subproc = ctx.get('subprocess' as never) as { spawn(spec: unknown): { done: Promise<unknown> } }
      await subproc.spawn({
        argv: ['/bin/echo', 'upgraded-ok'],
        cwd: workspace,
        env: { PATH: process.env.PATH ?? '/usr/bin:/bin' },
        stdio: 'ignore',
        graceMs: 1000,
      }).done
      expect(seenWrappedArgv.length).toBeGreaterThan(2)
    } finally {
      disposeIsolation()
    }

    const episodic = new RayEpisodicRuntime(ctx, { rayHome, policy, resolveChannel: () => 'lark' })
    disposables.push(episodic)
    const wiki = new PersonalWikiService(ctx, {
      vaultRoot: join(rayHome, 'state', 'personal-wiki', 'vault'),
      databasePath: wikiDbPath,
      reconcileIntervalMs: 0,
    })
    expect(wiki).toBeDefined()
    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      spoolPath: join(root, 'spool'),
      schedulerEnabled: false,
      defaultWorkspace: workspace,
      defaultAgentPreset: 'primary',
      agentProvider: 'deepseek',
      agentModel: 'deepseek-chat',
    })
    const ticketRuntime = ctx.assistantDelivery.workerTicketsRuntime()!
    const hotplug = new RayStatefulHotplugService(ctx, policy.raySelf!, { autoMountOnBoot: false })
    await hotplug.whenReady()
    const cognitive = new RayCognitiveLoopRuntime(ctx, policy, policy.raySelf!, { schedulerEnabled: false })
    disposables.push(cognitive)

    // 4. Verify zero data loss & clean schema migrations
    const upgradedPolicyDb = new DatabaseSync(policyDbPath, { readOnly: true })
    try {
      expect((upgradedPolicyDb.prepare('PRAGMA user_version').get() as { user_version: number }).user_version).toBe(8)
      const consumptionsTable = upgradedPolicyDb.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name='tool_approval_consumptions'").get()
      expect(consumptionsTable).toBeDefined()
      const legacyProp = upgradedPolicyDb.prepare('SELECT summary, status FROM approval_proposals WHERE id = ?').get('prop-legacy-1') as { summary: string; status: string }
      expect(legacyProp).toEqual({ summary: 'Legacy v0.3.5 wiki proposal', status: 'approved' })
      const legacyAudit = upgradedPolicyDb.prepare('SELECT reason_code FROM audit_events WHERE event_id = ?').get('evt-legacy-1') as { reason_code: string }
      expect(legacyAudit.reason_code).toBe('v0.3.5-seed')
    } finally {
      upgradedPolicyDb.close()
    }

    const upgradedEpDb = new DatabaseSync(episodesDbPath, { readOnly: true })
    try {
      const cols = (upgradedEpDb.prepare('PRAGMA table_info(ray_episode_turns)').all() as Array<{ name: string }>).map(c => c.name)
      expect(cols).toEqual(expect.arrayContaining(['trust_tier', 'tainted', 'provenance_json']))
      const recall = episodic.renderPromptContext({ query: 'LegacyOwnerFact-v035-sentinel' })
      expect(recall).toContain('LegacyOwnerFact-v035-sentinel port 26379')
    } finally {
      upgradedEpDb.close()
    }

    const upgradedTicketsDb = new DatabaseSync(ticketsDbPath, { readOnly: true })
    try {
      const cols = (upgradedTicketsDb.prepare('PRAGMA table_info(ray_tickets)').all() as Array<{ name: string }>).map(c => c.name)
      expect(cols).toEqual(expect.arrayContaining(['frozen_writable_roots_json', 'tainted', 'provenance_json']))
      expect(ticketRuntime.getTicket('ticket-legacy-1')?.title).toBe('Legacy Worker Ticket')
    } finally {
      upgradedTicketsDb.close()
    }

    const verifyCheck = new AcceptanceStore(verificationDbPath)
    verifyCheck.close()
    const wikiCheckDb = new DatabaseSync(wikiDbPath, { readOnly: true })
    expect((wikiCheckDb.prepare('SELECT status FROM wiki_proposals WHERE id = ?').get('wiki-legacy-1') as { status: string }).status).toBe('approved')
    wikiCheckDb.close()
    const hotplugCheckDb = new DatabaseSync(hotplugDbPath, { readOnly: true })
    expect((hotplugCheckDb.prepare('SELECT active_version FROM ray_hotplug_plugins WHERE slug = ?').get('legacy-tool') as { active_version: string }).active_version).toBe('0.1.0')
    hotplugCheckDb.close()
    expect(cognitive.listIdeas({ limit: 10 }).some(i => i.ideaId === 'idea-legacy-1')).toBe(true)

    const snap = policy.raySelf!.snapshot()
    expect(snap.manifest.protocol).toBe('ray-home/manifest/v1')
    expect(snap.manifest.rayId).toBe('ray-v035-sentinel')
    expect(snap.manifest.capabilities['skill:legacy']?.active).toBe(true)
    expect(snap.kernel.energy.maxConcurrentWorkers).toBe(4)
    expect(snap.kernel.credentialsExcludedFromRayHome).toBe(true)
    expect(snap.selfModel.selfSummary).toBe('Evolved v0.3.5 persona preserved across upgrade.')
    expect(await readFile(join(rayHome, 'self', 'autobiography.jsonl'), 'utf8')).toContain('Born in v0.3.5')
    expect(await readFile(sessionJsonlPath, 'utf8')).toContain('danger-full-access')

    // 5. Verify preset label & doctor output against upgraded profile
    const personalPatchRaw = await readFile(join(process.cwd(), 'plugins', 'personal-assistant', 'cordis.patch.yml'), 'utf8')
    const personalPatch = parse(personalPatchRaw) as Array<{ id: string; config?: { presets?: Record<string, { name?: string; description?: string }> } }>
    const permPresetRow = personalPatch.find(r => r.id === 'permission')
    expect(permPresetRow?.config?.presets?.['danger-full-access']).toMatchObject({
      name: '完全自主（沙箱保护）',
      description: '不逐条审批，可写范围见 doctor',
    })
    const larkPicker = renderLarkMessage({
      permissionPicker: {
        title: '运行权限模式',
        body: '请选择',
        current: 'full',
        callbackValues: { ask: 'a', auto: 'b', full: 'c' },
      },
    })
    expect(JSON.stringify(larkPicker.content)).toContain('完全自主（沙箱保护）')

    const cliDoctor = await collectLiveDoctorReport({
      dshHome,
      home: homeDir,
      platform: process.platform,
      env: { PATH: process.env.PATH ?? '/usr/bin:/bin', RAY_HOME: rayHome },
    })
    expect(cliDoctor.isolation?.defaultOn).toBe(true)
    expect(cliDoctor.isolation?.writableRoots).toContain(workspace)
    expect(cliDoctor.isolation?.writableRoots).toContain(join(rayHome, 'plugins', 'sources'))
    expect(cliDoctor.isolation?.denyMaskSummary.totalDenyPaths).toBeGreaterThan(20)
    expect(formatLiveDoctorReport(cliDoctor)).toContain('defaultOn=true')

    const setupDoctor = await inspectSetupDoctor({
      host: ctx,
      status: {
        feishu: { mode: 'handle', installed: false, enabled: false, appIdConfigured: false, connected: false, connection: 'absent' },
        traex: { entry: 'dsh-ray-traex-acp-provider', installed: true, enabled: false, command: 'traex' },
        agy: { entry: 'dsh-ray-traex-acp-provider', installed: true, enabled: false, command: 'agy' },
        defaultModel: { entry: 'agent-default-model', available: true, provider: 'deepseek-official', model: 'deepseek-v4-flash' },
        llmProviders: [{ id: 'deepseek-official', name: 'DeepSeek' }],
        host: { settings: true, pluginManager: true, bundles: 'ok', plugins: 'ok' },
        dependencies: [],
        evaluation: { intakeAgreement: 'absent' },
        bundles: [],
        plugins: [{ entryId: 'web-app', moduleName: '@deepseek-ai/dsh-web-app', enabled: true, fiberPhase: 'active' }],
      } as never,
      descriptors: [],
      prober: new CodingToolProber(async () => ({ stdout: '', stderr: '', exitCode: 1, errorCode: 'ENOENT' })),
      env: { HOME: homeDir, RAY_HOME: rayHome, DSH_HOME: dshHome },
    })
    expect(setupDoctor.isolation?.defaultOn).toBe(true)
    expect(setupDoctor.isolation?.writableRoots).toContain(join(rayHome, 'plugins', 'sources'))
    expect(setupDoctor.isolation?.denyMaskSummary.totalDenyPaths).toBeGreaterThan(20)

    cognitive.dispose()
  }, 30_000)
})
