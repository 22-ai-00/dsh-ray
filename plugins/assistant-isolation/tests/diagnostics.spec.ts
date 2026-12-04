import { spawnSync } from 'node:child_process'
import { chmodSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, symlinkSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { tmpdir } from 'node:os'
import { DatabaseSync } from 'node:sqlite'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { afterEach, describe, expect, it } from 'vitest'
import { inspectHostIsolationDiagnostics, inspectIsolationGrant } from '../src/diagnostics.ts'
import { IsolationLedger } from '../src/ledger.ts'
import type { IsolationGrant, IsolationIdentity } from '../src/types.ts'

const roots: string[] = []
afterEach(() => { for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true }) })
const now = () => 10_000
const identity: IsolationIdentity = { principalDigest: 'a'.repeat(64), principalRecordId: 'record-1', principalVersion: 1, workspace: '/work', agentPreset: 'primary' }
const grant = (changes: Partial<IsolationGrant> = {}): IsolationGrant => ({ ...identity, id: 'grant-1', revision: 1, expiresAt: 100_000, maxRuns: 2, maxTotalDurationMs: 1_000, ...changes })
function root(): string { const value = realpathSync(mkdtempSync(join(tmpdir(), 'isolation-diagnostics-'))); roots.push(value); return value }
function prepare(ledger: IsolationLedger, key = 'key') {
  return ledger.prepare({ identity, sessionId: 'session-1', grantId: 'grant-1', idempotencyKey: key, requestDigest: `digest-${key}`, durationMs: 500, backend: 'macos-seatbelt' }).job
}

describe('read-only isolation grant diagnostics', () => {
  it('reports durable cumulative usage and unresolved unknown jobs without consuming more authority', () => {
    const stateRoot = root(); const ledger = new IsolationLedger(join(stateRoot, 'ledger.sqlite'), { now }); const configured = grant()
    ledger.syncGrants([configured]); const job = prepare(ledger); ledger.settle(job.id, job.version, { jobId: job.id, status: 'unknown', quiescent: false, stdout: '', stderr: '', artifacts: [] })
    const before = readFileSync(join(stateRoot, 'ledger.sqlite'))
    const durable = new DatabaseSync(join(stateRoot, 'ledger.sqlite'), { readOnly: true })
    const beforeRows = durable.prepare('SELECT (SELECT COUNT(*) FROM isolation_grants) AS grants, (SELECT COUNT(*) FROM isolation_jobs) AS jobs, (SELECT COUNT(*) FROM isolation_audit) AS audit, (SELECT COUNT(*) FROM isolation_controller) AS controller').get()
    durable.close()
    const wal = join(stateRoot, 'ledger.sqlite-wal'); const beforeWal = existsSync(wal) ? readFileSync(wal) : undefined
    const diagnostic = inspectIsolationGrant({ stateRoot, grant: configured, now: 10_000 })
    const after = readFileSync(join(stateRoot, 'ledger.sqlite'))
    const afterDatabase = new DatabaseSync(join(stateRoot, 'ledger.sqlite'), { readOnly: true })
    const afterRows = afterDatabase.prepare('SELECT (SELECT COUNT(*) FROM isolation_grants) AS grants, (SELECT COUNT(*) FROM isolation_jobs) AS jobs, (SELECT COUNT(*) FROM isolation_audit) AS audit, (SELECT COUNT(*) FROM isolation_controller) AS controller').get()
    afterDatabase.close()
    const afterWal = existsSync(wal) ? readFileSync(wal) : undefined
    expect(diagnostic).toEqual(expect.objectContaining({ status: 'available', runsUsed: 1, durationReservedMs: 500, remainingRuns: 1, remainingDurationMs: 500, activeJobs: 1, unknownJobs: 1 }))
    expect(after).toEqual(before)
    expect(afterRows).toEqual(beforeRows)
    expect(afterWal).toEqual(beforeWal)
    ledger.close()
  })

  it('reads schema 7, 8 and 9 without migrating or changing either schema marker', () => {
    const stateRoot = root(); const file = join(stateRoot, 'ledger.sqlite'); const ledger = new IsolationLedger(file, { now })
    ledger.syncGrants([grant()]); ledger.close()
    for (const version of [7, 8, 9]) {
      const database = new DatabaseSync(file)
      database.exec(`PRAGMA user_version=${version}; UPDATE schema_meta SET value='${version}' WHERE key='schema-version';`); database.close()
      const before = readFileSync(file)
      expect(inspectIsolationGrant({ stateRoot, grant: grant(), now: 10_000 })).toMatchObject({ status: 'available', runsUsed: 0 })
      expect(readFileSync(file)).toEqual(before)
      const checked = new DatabaseSync(file, { readOnly: true })
      expect(checked.prepare('PRAGMA user_version').get()).toMatchObject({ user_version: version })
      expect(checked.prepare("SELECT value FROM schema_meta WHERE key='schema-version'").get()).toMatchObject({ value: String(version) })
      checked.close()
    }
  })

  it('classifies revocation, expiry, and exhausted historical budgets without refunding unknown work', () => {
    const stateRoot = root(); const configured = grant({ maxRuns: 1, maxTotalDurationMs: 500 }); const ledger = new IsolationLedger(join(stateRoot, 'ledger.sqlite'), { now })
    ledger.syncGrants([configured]); const job = prepare(ledger); ledger.settle(job.id, job.version, { jobId: job.id, status: 'unknown', quiescent: false, stdout: '', stderr: '', artifacts: [] }); ledger.revoke(configured.id, configured.revision, 'operator')
    const revoked = inspectIsolationGrant({ stateRoot, grant: configured, now: 10_000 })
    expect(revoked).toMatchObject({ status: 'ineligible', runsUsed: 1, durationReservedMs: 500, remainingRuns: 0, remainingDurationMs: 0 })
    expect(revoked.reasons).toEqual(expect.arrayContaining(['grant-revoked', 'max-runs-exhausted', 'duration-budget-exhausted']))
    expect(inspectIsolationGrant({ stateRoot, grant: configured, now: configured.expiresAt }).reasons).toContain('grant-expired')
    ledger.close()
  })

  it('fails closed for a missing database, unsupported schema, and configured grant drift without creating state', () => {
    const missing = join(root(), 'absent-state')
    expect(inspectIsolationGrant({ stateRoot: missing, grant: grant(), now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['database-missing'] })
    expect(existsSync(missing)).toBe(false)
    const stateRoot = root(); const file = join(stateRoot, 'ledger.sqlite'); const database = new DatabaseSync(file)
    database.exec('CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT; PRAGMA user_version=5;'); database.close()
    expect(inspectIsolationGrant({ stateRoot, grant: grant(), now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['schema-unsupported'] })
    const configuredRoot = root(); const ledger = new IsolationLedger(join(configuredRoot, 'ledger.sqlite'), { now }); const configured = grant(); ledger.syncGrants([configured])
    expect(inspectIsolationGrant({ stateRoot: configuredRoot, grant: { ...configured, revision: 2 }, now: 10_000 })).toMatchObject({ status: 'ineligible', reasons: ['grant-config-mismatch'] })
    ledger.close()
  })

  it('counts all historical grant revisions, rejects invalid inputs, corrupt files, and symlinked databases', () => {
    const stateRoot = root(); const ledger = new IsolationLedger(join(stateRoot, 'ledger.sqlite'), { now }); const first = grant({ revision: 1, maxRuns: 3, maxTotalDurationMs: 2_000 })
    ledger.syncGrants([first]); const job = prepare(ledger); ledger.settle(job.id, job.version, { jobId: job.id, status: 'succeeded', quiescent: true, exitCode: 0, stdout: '', stderr: '', artifacts: [] })
    const current = { ...first, revision: 2, maxRuns: 4, maxTotalDurationMs: 3_000 }
    ledger.syncGrants([current])
    expect(inspectIsolationGrant({ stateRoot, grant: current, now: 10_000 })).toMatchObject({ runsUsed: 1, durationReservedMs: 500, remainingRuns: 3, remainingDurationMs: 2_500, unknownJobs: 0 })
    expect(() => inspectIsolationGrant({ stateRoot: 'relative', grant: current, now: 10_000 })).toThrow(/invalid/i)
    expect(() => inspectIsolationGrant({ stateRoot, grant: { ...current, principalDigest: 'bad' }, now: 10_000 })).toThrow(/invalid/i)
    ledger.close()

    const corruptRoot = root(); writeFileSync(join(corruptRoot, 'ledger.sqlite'), 'not a sqlite database')
    expect(inspectIsolationGrant({ stateRoot: corruptRoot, grant: current, now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['database-corrupt'] })
    const linkRoot = root(); symlinkSync(join(stateRoot, 'ledger.sqlite'), join(linkRoot, 'ledger.sqlite'))
    expect(inspectIsolationGrant({ stateRoot: linkRoot, grant: current, now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['database-unavailable'] })
  })

  it('rejects state-root symlinks, symlinked parents, non-directories, and broad permissions without repairing them', () => {
    const configured = grant(); const actualParent = root(); const actualState = join(actualParent, 'state')
    const ledger = new IsolationLedger(join(actualState, 'ledger.sqlite'), { now }); ledger.syncGrants([configured]); ledger.close()
    const directLink = root(); rmSync(directLink, { recursive: true, force: true }); symlinkSync(actualState, directLink)
    expect(inspectIsolationGrant({ stateRoot: directLink, grant: configured, now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['database-unavailable'] })
    const parentLink = root(); rmSync(parentLink, { recursive: true, force: true }); symlinkSync(actualParent, parentLink)
    expect(inspectIsolationGrant({ stateRoot: join(parentLink, 'state'), grant: configured, now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['database-unavailable'] })
    const notDirectory = join(root(), 'not-a-directory'); writeFileSync(notDirectory, '')
    expect(inspectIsolationGrant({ stateRoot: notDirectory, grant: configured, now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['database-unavailable'] })
    chmodSync(actualState, 0o755)
    expect(inspectIsolationGrant({ stateRoot: actualState, grant: configured, now: 10_000 })).toMatchObject({ status: 'unavailable', reasons: ['database-unavailable'] })
    expect((statSync(actualState).mode & 0o777)).toBe(0o755)
  })

  it('reports host OS isolation diagnostics including backend, userns probe, writable roots, and unified deny summary', () => {
    const base = root()
    const rayHome = join(base, 'ray-home')
    const dshHome = join(base, 'dsh-home')
    const ws = join(base, 'workspace')
    const diag = inspectHostIsolationDiagnostics({
      cwd: ws,
      rayHome,
      dshHome,
      homeDir: base,
      platform: 'linux',
    })
    expect(diag.platform).toBe('linux')
    expect(diag.backend).toBe('linux-native')
    expect(diag.defaultOn).toBe(true)
    expect(diag.envIsolation).toBe('clearenv-allowlist')
    expect(diag.usernsProbe).toBeDefined()
    expect(diag.writableRoots).toContain(ws)
    expect(diag.writableRoots).toContain(join(rayHome, 'plugins', 'sources'))
    expect(diag.denySummary.dshHome).toBe(dshHome)
    expect(diag.denySummary.rayHome).toBe(rayHome)
    expect(diag.denySummary.totalDenyPaths).toBeGreaterThan(20)
    expect(diag.denyPaths).toContain(join(dshHome, '.credentials.yaml'))
    expect(diag.denyPaths).toContain(join(rayHome, 'kernel'))

    const crossPlatform = process.platform === 'darwin' ? 'linux' : 'darwin'
    const crossDiag = inspectHostIsolationDiagnostics({
      cwd: ws,
      rayHome,
      dshHome,
      homeDir: base,
      platform: crossPlatform,
    })
    expect(crossDiag.platform).toBe(crossPlatform)
    expect(crossDiag.writableRoots).toContain(ws)

    const winDiag = inspectHostIsolationDiagnostics({
      cwd: 'C:\\Users\\ray\\ws',
      dshHome: 'C:\\Users\\ray\\.dsh',
      homeDir: 'C:\\Users\\ray',
      platform: 'win32',
    })
    expect(winDiag.backend).toBe('windows-job')
    expect(winDiag.windowsJob?.note).toMatch(/without Linux\/macOS filesystem path masking/iu)

    if (process.platform !== 'win32') {
      const symParent = root()
      const realHome = join(symParent, 'real-base')
      const linkHome = join(symParent, 'link-base')
      const realWs = join(realHome, 'workspace')
      mkdirSync(realHome, { recursive: true })
      symlinkSync(realHome, linkHome, 'dir')
      const symDiag = inspectHostIsolationDiagnostics({
        cwd: join(linkHome, 'workspace'),
        rayHome: join(linkHome, 'ray-home'),
        dshHome: join(linkHome, 'dsh-home'),
        homeDir: linkHome,
      })
      expect(symDiag.writableRoots).toContain(realWs)
    }
  })

  it('imports @dsh-ray/assistant-isolation cleanly in a cold profile without yaml and still parses profile YAML when yaml is available', () => {
    const pkgRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..')
    const repoRoot = resolve(pkgRoot, '../..')
    expect(existsSync(join(pkgRoot, 'lib', 'index.js'))).toBe(true)

    const coldBase = root()
    const profile = join(coldBase, 'profile')
    const dshRayScope = join(profile, 'node_modules', '@dsh-ray')
    const deepseekScope = join(profile, 'node_modules', '@deepseek-ai')
    mkdirSync(dshRayScope, { recursive: true })
    mkdirSync(deepseekScope, { recursive: true })

    const isoDest = join(dshRayScope, 'assistant-isolation')
    mkdirSync(isoDest, { recursive: true })
    cpSync(join(pkgRoot, 'package.json'), join(isoDest, 'package.json'))
    cpSync(join(pkgRoot, 'lib'), join(isoDest, 'lib'), { recursive: true })

    const linkType = process.platform === 'win32' ? 'junction' : 'dir'
    for (const pkg of ['assistant-growth-contract', 'task-acceptance-contract']) {
      symlinkSync(realpathSync(join(repoRoot, 'packages', pkg)), join(dshRayScope, pkg), linkType)
    }
    for (const slug of ['cordis', 'dsh-tools', 'schemastery']) {
      symlinkSync(realpathSync(join(pkgRoot, 'node_modules', '@deepseek-ai', slug)), join(deepseekScope, slug), linkType)
    }

    const dshHome = join(coldBase, 'dsh-home')
    const rayHome = join(coldBase, 'ray-home')
    const ws = join(coldBase, 'ws')
    const webProfileDir = join(dshHome, 'profiles', 'web')
    mkdirSync(webProfileDir, { recursive: true })
    mkdirSync(ws, { recursive: true })
    writeFileSync(join(webProfileDir, 'cordis.patch.yml'), [
      '- id: mcp-manager',
      '  name: "@deepseek-ai/dsh-mcp-manager"',
      '  config:',
      '    servers:',
      '      srv_ok:',
      '        transport: stdio',
      '        command: /usr/bin/env',
      '        env:',
      '          MCP_TOKEN: "${credential:MCP_TOKEN}"',
      '      srv_lit:',
      '        transport: stdio',
      '        command: /usr/bin/env',
      '        env:',
      '          GITHUB_TOKEN: ghp_cold_profile_canary_1234567890',
    ].join('\n'), 'utf8')

    const isoUrl = pathToFileURL(join(isoDest, 'lib', 'index.js')).href
    const coldScript = `
      const iso = await import(${JSON.stringify(isoUrl)});
      if (typeof iso.inspectHostIsolationDiagnostics !== 'function') throw new Error('missing export');
      const diag = iso.inspectHostIsolationDiagnostics({
        cwd: ${JSON.stringify(ws)},
        rayHome: ${JSON.stringify(rayHome)},
        dshHome: ${JSON.stringify(dshHome)},
        homeDir: ${JSON.stringify(coldBase)},
      });
      process.stdout.write(JSON.stringify({
        note: diag.mcpIsolation.note,
        servers: diag.mcpIsolation.servers,
        flaggedCount: diag.mcpIsolation.flaggedCount,
      }));
    `
    const coldRun = spawnSync(process.execPath, ['--input-type=module', '-e', coldScript], {
      cwd: profile,
      encoding: 'utf8',
      timeout: 15_000,
    })
    expect(coldRun.status, coldRun.stderr).toBe(0)
    const coldParsed = JSON.parse(coldRun.stdout) as { note: string; servers: unknown[]; flaggedCount: number }
    expect(coldParsed.note).toContain('unavailable')
    expect(coldParsed.servers).toEqual([])
    expect(coldParsed.flaggedCount).toBe(0)

    // With yaml installed in the normal runtime, cordis.patch.yml MCP servers are parsed as expected.
    const normalDiag = inspectHostIsolationDiagnostics({
      cwd: ws,
      rayHome,
      dshHome,
      homeDir: coldBase,
    })
    expect(normalDiag.mcpIsolation.note).not.toContain('unavailable')
    expect(normalDiag.mcpIsolation.flaggedCount).toBe(1)
    expect(normalDiag.mcpIsolation.servers.find(s => s.serverName === 'srv_ok')).toMatchObject({
      status: 'credential-ref',
      credentialRefsCount: 1,
      flaggedKeys: [],
    })
    expect(normalDiag.mcpIsolation.servers.find(s => s.serverName === 'srv_lit')).toMatchObject({
      status: 'literal-secret-flagged',
      flaggedKeys: ['env.GITHUB_TOKEN'],
    })
  })
})
