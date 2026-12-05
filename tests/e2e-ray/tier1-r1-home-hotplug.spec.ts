import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { chmod, mkdir, readdir, readFile, symlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { promisify } from 'node:util'
import { Context } from '@deepseek-ai/cordis'
import { createAssistantMessage, createUserMessage, ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
import { afterEach, describe, expect, it } from 'vitest'
import {
  createRayCordisHarness,
  waitUntil,
  type AssistantPolicyService,
  type RayCordisHarness,
  type ScriptedStreamHandler,
} from './helpers/cordis-ray-harness.ts'
import { loadDshSystemPrompt, loadWorkspacePackage, readCordisPatch } from './helpers/packages.ts'
import {
  createIsolatedRayEnv,
  createRayWorkspaceTracker,
  repoRoot,
} from './helpers/workspace.ts'

const execFileAsync = promisify(execFile)

async function withEnvOverrides<T>(
  overrides: Readonly<Record<string, string | undefined>>,
  fn: () => Promise<T>,
): Promise<T> {
  const previous = new Map<string, string | undefined>()
  for (const [key, value] of Object.entries(overrides)) {
    previous.set(key, process.env[key])
    if (value === undefined) {
      delete process.env[key]
    } else {
      process.env[key] = value
    }
  }
  try {
    return await fn()
  } finally {
    for (const [key, value] of previous.entries()) {
      if (value === undefined) {
        delete process.env[key]
      } else {
        process.env[key] = value
      }
    }
  }
}

async function captureStdout<T>(fn: () => Promise<T>): Promise<{ result: T; stdout: string }> {
  const chunks: string[] = []
  const originalWrite = process.stdout.write.bind(process.stdout)
  const intercept = ((chunk: unknown, ...rest: unknown[]): boolean => {
    chunks.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk as Uint8Array).toString('utf8'))
    const cb = rest.find((arg): arg is () => void => typeof arg === 'function')
    cb?.()
    return true
  }) as typeof process.stdout.write
  process.stdout.write = intercept
  try {
    const result = await fn()
    return { result, stdout: chunks.join('') }
  } finally {
    process.stdout.write = originalWrite
  }
}

function seedSimpleSqlite(dbPath: string, tableName: string, rowValue: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`CREATE TABLE IF NOT EXISTS "${tableName}" (id INTEGER PRIMARY KEY, val TEXT NOT NULL);`)
    db.prepare(`INSERT INTO "${tableName}" (val) VALUES (?);`).run(rowValue)
  } finally {
    db.close()
  }
}

function readSimpleSqliteValues(dbPath: string, tableName: string): string[] {
  const db = new DatabaseSync(dbPath, { readOnly: true })
  try {
    const rows = db.prepare(`SELECT val FROM "${tableName}" ORDER BY id ASC`).all() as Array<{ val: string }>
    return rows.map(r => r.val)
  } finally {
    db.close()
  }
}

function appendE2eTurn(session: Session, turnNumber: number, userText: string, assistantText: string): void {
  const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
  s.append('turn/start', { turn: turnNumber })
  s.append(
    'user/message',
    createUserMessage({
      content: [{ type: 'text', text: userText }],
      source: { kind: 'user' },
    }),
    { surfaceOp: 'append' },
  )
  s.append(
    'assistant/message',
    {
      turn: turnNumber,
      step: 1,
      attemptId: `att_${turnNumber}`,
      revision: 1,
      message: createAssistantMessage({
        source: { provider: 'mock', model: 'ray-fast' },
        content: [{ type: 'text', text: assistantText }],
      }),
    },
    { surfaceOp: 'append' },
  )
  s.append('turn/end', { turn: turnNumber, reason: { kind: 'completed' } })
}

async function execE2eTool(
  h: RayCordisHarness,
  agent: unknown,
  toolName: string,
  args: Record<string, unknown>,
): Promise<{ isError: boolean; text: string; json: unknown }> {
  const signal = new AbortController().signal
  const sess = (agent as {
    session?: {
      snapshotEvents?: () => Array<{ type: string; data?: { turn?: number } }>
      append?: (type: string, data: unknown) => void
    }
  }).session
  let openedTurn: number | undefined
  if (sess?.snapshotEvents !== undefined && sess.append !== undefined) {
    let inTurn = false
    let maxTurn = 0
    for (const ev of sess.snapshotEvents()) {
      if (ev.type === 'turn/start') {
        inTurn = true
        if (typeof ev.data?.turn === 'number' && ev.data.turn > maxTurn) maxTurn = ev.data.turn
      } else if (ev.type === 'turn/end') {
        inTurn = false
      }
    }
    if (!inTurn) {
      openedTurn = maxTurn + 1
      sess.append('turn/start', { turn: openedTurn })
    }
  }
  try {
    const toolSet = await h.ctx.tools.resolve({
      agent: agent as never,
      modelSelection: { provider: 'mock', model: 'ray-fast' } as never,
      signal,
    })
    const batch = await h.ctx.tools.execute({
      calls: [
        {
          type: 'tool-call',
          id: ToolCallId(`call-${toolName}-${Date.now()}`),
          name: toolName,
          arguments: JSON.stringify(args),
        },
      ],
      agent: agent as never,
      toolSet,
      signal,
    })
    const first = batch.results[0]?.result
    const text = first?.content?.map(b => (b.type === 'text' ? b.text : '')).join('') ?? ''
    let json: unknown = undefined
    try {
      json = text ? JSON.parse(text) : undefined
    } catch {
      json = undefined
    }
    return { isError: Boolean(first?.isError), text, json }
  } finally {
    if (openedTurn !== undefined && sess?.append !== undefined) {
      sess.append('turn/end', { turn: openedTurn, reason: { kind: 'completed' } })
    }
  }
}

function createDeliveryToolDriver() {
  const queue: Array<{
    tag: string
    toolName: string
    args: Record<string, unknown>
    done: boolean
    result?: { isError: boolean; text: string; json: unknown }
  }> = []

  const llmStream: ScriptedStreamHandler = async function* (options, ctxInfo) {
    const req = queue.find(item => !item.done)
    if (req !== undefined) {
      for (const msg of options.messages) {
        if (msg.role === 'tool' && String((msg as { toolCallId?: unknown }).toolCallId ?? '') === `tc-${req.tag}`) {
          const blocks = Array.isArray(msg.content) ? msg.content : []
          const text = blocks
            .map(b => (b !== null && typeof b === 'object' && 'text' in b ? String((b as { text?: unknown }).text ?? '') : ''))
            .join('')
          let json: unknown = undefined
          try {
            json = text ? JSON.parse(text) : undefined
          } catch {
            json = undefined
          }
          req.result = { isError: Boolean((msg as { isError?: unknown }).isError), text, json }
          req.done = true
        }
      }
    }
    if (req !== undefined && !req.done) {
      const callId = ToolCallId(`tc-${req.tag}`)
      const argsJson = JSON.stringify(req.args)
      yield { type: 'block-start', index: 0, blockType: 'tool-call' }
      yield { type: 'tool-call-delta', index: 0, id: callId, name: req.toolName, argumentsDelta: argsJson }
      yield {
        type: 'block-end',
        index: 0,
        block: { type: 'tool-call', id: callId, name: req.toolName, arguments: argsJson },
      }
      yield { type: 'finish', reason: { kind: 'tool-calls' } }
      return
    }
    const reply = `ok-${ctxInfo.callIndex}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text: reply }
    yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }

  async function invoke(
    h: RayCordisHarness,
    principal: { channel: string; account: string; tenant: string; user: string },
    chat: string,
    toolName: string,
    args: Record<string, unknown>,
  ): Promise<{ isError: boolean; text: string; json: unknown }> {
    const tag = `${toolName}-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`
    const entry: (typeof queue)[number] = { tag, toolName, args, done: false }
    queue.push(entry)
    await h.delivery!.acceptInbound({
      channel: principal.channel,
      account: principal.account,
      eventId: `ev-${tag}`,
      occurredAt: Date.now(),
      principal: principal as never,
      conversation: {
        channel: principal.channel,
        account: principal.account,
        tenant: principal.tenant,
        kind: 'dm',
        chat,
      },
      kind: 'text',
      text: `invoke ${toolName}`,
    })
    await h.delivery!.tick()
    await h.delivery!.whenIdle()
    await h.delivery!.tick()
    await h.delivery!.whenIdle()
    return entry.result ?? { isError: true, text: 'tool-not-executed-in-delivery-turn', json: undefined }
  }

  return { llmStream, invoke }
}

function createProviderServicePluginSource(serviceName: string, versionLabel: string, extraMethod = ''): string {
  return [
    "import { Service } from '@deepseek-ai/cordis'",
    `export class ${serviceName}Impl extends Service {`,
    '  constructor(ctx) {',
    `    super(ctx, ${JSON.stringify(serviceName)})`,
    '  }',
    '  version() {',
    `    return ${JSON.stringify(versionLabel)}`,
    '  }',
    extraMethod,
    '}',
    `export default ${serviceName}Impl`,
    '',
  ].join('\n')
}

describe('Tier 1 R1: Repo-Independent Ray Home, Migration & Standalone Hotplug (Features 1-7)', () => {
  const tracker = createRayWorkspaceTracker()
  const harnesses: RayCordisHarness[] = []
  const contexts: Context[] = []

  afterEach(async () => {
    while (harnesses.length > 0) {
      const h = harnesses.pop()!
      await h.disposeAll()
    }
    while (contexts.length > 0) {
      const c = contexts.pop()!
      await c.fiber.dispose()
    }
    await tracker.cleanupAll()
  })

  // =========================================================================
  // Feature 1: Default ~/.ray Auto-Init & Resolution
  // =========================================================================
  describe('Feature 1: Default ~/.ray Auto-Init & Resolution', () => {
    it('T1-F1-01: AssistantPolicyService auto-initializes ~/.ray when rayHome and RAY_HOME are omitted', async () => {
      const ws = await tracker.create('t1-f1-01-')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')

      await withEnvOverrides({ HOME: ws.root, RAY_HOME: undefined, DSH_HOME: ws.dshHome }, async () => {
        const ctx = new Context()
        contexts.push(ctx)
        await ctx.plugin(policyMod.AssistantPolicyService as never, {} as never)
        const policy = ctx.get('assistantPolicy' as never) as AssistantPolicyService | undefined
        expect(policy).toBeDefined()
        await policy?.raySelf?.whenReady()

        const expectedRayHome = join(ws.root, '.ray')
        expect(policy?.rayHomeDir()).toBe(expectedRayHome)
        expect(existsSync(join(expectedRayHome, 'kernel', 'kernel.json'))).toBe(true)
        expect(existsSync(join(expectedRayHome, 'self', 'self-model.json'))).toBe(true)
        expect(existsSync(join(expectedRayHome, 'self', 'autobiography.jsonl'))).toBe(true)
        expect(existsSync(join(expectedRayHome, 'manifest.json'))).toBe(true)
        expect(existsSync(join(expectedRayHome, 'state', 'assistant-policy', 'policy.sqlite'))).toBe(true)

        const manifest = JSON.parse(await readFile(join(expectedRayHome, 'manifest.json'), 'utf8')) as {
          protocol: string
        }
        expect(manifest.protocol).toBe('ray-home/manifest/v1')

        const kernel = JSON.parse(await readFile(join(expectedRayHome, 'kernel', 'kernel.json'), 'utf8')) as {
          energy: {
            dailyTokenCap: number
            maxConcurrentWorkers: number
            freeEnergyRatioBp: number
            freeEnergyReserveRatio: number
            windDownUtilizationRatio: number
          }
        }
        expect(kernel.energy).toMatchObject({
          dailyTokenCap: 1_000_000,
          maxConcurrentWorkers: 4,
          freeEnergyRatioBp: 2_000,
          freeEnergyReserveRatio: 0.15,
          windDownUtilizationRatio: 0.85,
        })
      })
    })

    it('T1-F1-02: resolveConfiguredRayHome and defaultUserRayHome honor RAY_HOME override and ~/.ray default', async () => {
      const ws = await tracker.create('t1-f1-02-')
      const contract = await loadWorkspacePackage<{
        defaultUserRayHome: (env?: NodeJS.ProcessEnv) => string
        resolveConfiguredRayHome: (configRayHome: string | false | undefined, env?: NodeJS.ProcessEnv) => string | undefined
      }>('assistant-growth-contract')
      const policyMod = await loadWorkspacePackage<{
        defaultUserRayHome: (env?: NodeJS.ProcessEnv) => string
        resolveConfiguredRayHome: (configRayHome: string | false | undefined, env?: NodeJS.ProcessEnv) => string | undefined
      }>('assistant-policy')

      const envUnset: NodeJS.ProcessEnv = { HOME: ws.root }
      const envSet: NodeJS.ProcessEnv = { HOME: ws.root, RAY_HOME: ws.rayHome }
      const explicitCustom = join(ws.root, 'custom-ray-home')

      for (const api of [contract, policyMod]) {
        expect(api.defaultUserRayHome(envUnset)).toBe(join(ws.root, '.ray'))
        expect(api.resolveConfiguredRayHome(undefined, envUnset)).toBe(join(ws.root, '.ray'))
        expect(api.defaultUserRayHome(envSet)).toBe(ws.rayHome)
        expect(api.resolveConfiguredRayHome(undefined, envSet)).toBe(ws.rayHome)
        expect(api.resolveConfiguredRayHome(explicitCustom, envSet)).toBe(explicitCustom)
      }
    })

    it('T1-F1-03: dsh-ray home init and status produce canonical ray-home/manifest/v1 and body kernel', async () => {
      const ws = await tracker.create('t1-f1-03-')
      const env = await createIsolatedRayEnv(ws, { RAY_HOME: undefined })
      const cli = await loadWorkspacePackage<{
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      const initRun = await captureStdout(() =>
        cli.runHomeCommand(['init', '--json'], { dshHome: ws.dshHome, json: true, env }),
      )
      expect(initRun.result).toBe(0)
      const expectedRayHome = join(ws.root, '.ray')
      expect(existsSync(join(expectedRayHome, 'manifest.json'))).toBe(true)

      const statusRun = await captureStdout(() =>
        cli.runHomeCommand(['status', '--json'], { dshHome: ws.dshHome, json: true, env }),
      )
      expect(statusRun.result).toBe(0)
      const status = JSON.parse(statusRun.stdout) as {
        exists: boolean
        rayHome: string
        idealsCount: number
        activeStageGoalsCount: number
      }
      expect(status.exists).toBe(true)
      expect(status.rayHome).toBe(expectedRayHome)
      expect(status.idealsCount).toBeGreaterThanOrEqual(2)
      expect(status.activeStageGoalsCount).toBeGreaterThanOrEqual(2)

      const manifest = JSON.parse(await readFile(join(expectedRayHome, 'manifest.json'), 'utf8')) as {
        protocol: string
      }
      expect(manifest.protocol).toBe('ray-home/manifest/v1')
      const kernel = JSON.parse(await readFile(join(expectedRayHome, 'kernel', 'kernel.json'), 'utf8')) as {
        energy: { dailyTokenCap: number; maxConcurrentWorkers: number }
      }
      expect(kernel.energy.dailyTokenCap).toBe(1_000_000)
      expect(kernel.energy.maxConcurrentWorkers).toBe(4)
    })

    it('T1-F1-04: ownerConsole.raySelfSnapshot and systemPrompt expose active Ray Home and Wenyao persona', async () => {
      const ws = await tracker.create('t1-f1-04-')
      const h = await createRayCordisHarness({
        workspace: ws,
        policy: {},
        ownerConsole: true,
        delivery: false,
      })
      harnesses.push(h)

      const session = h.ctx.sessions.create(SessionId('owner-snap-1'), {
        meta: { cwd: ws.workspace, agentPreset: 'standard' },
      })
      h.policy?.raySelf?.setSessionRole(String(session.id), 'front-consciousness')

      const oc = h.ownerConsole as unknown as {
        raySelfSnapshot: () => Promise<{
          active: boolean
          rayHome: string
          selfModel: { name: string }
          energy: { dailyTokenCap: number }
        }>
      }
      const snap = await oc.raySelfSnapshot()
      expect(snap.active).toBe(true)
      expect(snap.rayHome).toBe(ws.rayHome)
      expect(snap.selfModel.name).toBe('文鳐')
      expect(snap.energy.dailyTokenCap).toBe(1_000_000)

      const { renderPrompt, renderContextSnapshot } = await loadDshSystemPrompt<{
        renderPrompt: (assembled: unknown) => string
        renderContextSnapshot: (assembled: unknown) => string
      }>()
      const assembled = await h.ctx.systemPrompt.assemble({ scope: { id: session.id, session } as never })
      expect(renderPrompt(assembled)).toContain('文鳐')
      expect(renderContextSnapshot(assembled)).toContain(ws.rayHome)
    })

    it('T1-F1-05: plugins/assistant-policy/cordis.patch.yml omits hardcoded dshHomePath and enables default Ray Home', async () => {
      const patch = await readCordisPatch('assistant-policy')
      const rows = patch.parsed as Array<{ '- insert'?: unknown; insert?: unknown }>
      expect(Array.isArray(rows)).toBe(true)
      const insertRow = rows[0] as Record<string, unknown> | undefined
      const inserted = (insertRow?.['insert'] as Array<Record<string, unknown>> | undefined)?.[0]
      expect(inserted).toBeDefined()
      const cfg = (inserted?.['config'] as Record<string, unknown> | undefined) ?? {}
      expect(cfg['databasePath']).toBeUndefined()
      expect(cfg['rayHome']).not.toBe(false)
      expect(cfg['rayHome']).not.toBe('disabled')
      expect(patch.raw).not.toContain('dshHomePath')
    })
  })

  // =========================================================================
  // Feature 2: migrateDshHomeToRayHome & Path Allowance
  // =========================================================================
  describe('Feature 2: migrateDshHomeToRayHome & Path Allowance', () => {
    it('T1-F2-01: home migrate handles - insert: and - update: YAML blocks with !!js dshHomePath', async () => {
      const ws = await tracker.create('t1-f2-01-')
      const env = await createIsolatedRayEnv(ws)
      const cli = await loadWorkspacePackage<{
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; profile?: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      await mkdir(join(ws.dshHome, 'assistant-policy'), { recursive: true })
      await mkdir(join(ws.dshHome, 'personal-memory'), { recursive: true })
      await mkdir(join(ws.dshHome, 'assistant-delivery'), { recursive: true })
      await mkdir(join(ws.dshHome, 'profiles', 'desktop'), { recursive: true })

      seedSimpleSqlite(join(ws.dshHome, 'assistant-policy', 'policy.sqlite'), 'p_items', 'policy-row-1')
      seedSimpleSqlite(join(ws.dshHome, 'personal-memory', 'memory.sqlite'), 'm_items', 'memory-row-1')
      seedSimpleSqlite(join(ws.dshHome, 'assistant-delivery', 'state.sqlite'), 'd_items', 'delivery-row-1')

      const patchYaml = [
        '- insert:',
        '    - id: dsh-ray-assistant-policy',
        '      name: "@dsh-ray/assistant-policy"',
        '      config:',
        "        databasePath: !!js dshHomePath('assistant-policy/policy.sqlite')",
        '    - id: dsh-ray-personal-memory',
        '      name: "@dsh-ray/personal-memory"',
        '      config:',
        "        databasePath: !!js dshHomePath('personal-memory/memory.sqlite')",
        '- update:',
        '    id: dsh-ray-assistant-delivery',
        '    config:',
        "      databasePath: !!js dshHomePath('assistant-delivery/state.sqlite')",
        '',
      ].join('\n')
      const profilePatchPath = join(ws.dshHome, 'profiles', 'desktop', 'cordis.patch.yml')
      await writeFile(profilePatchPath, patchYaml, 'utf8')

      const { result, stdout } = await captureStdout(() =>
        cli.runHomeCommand(
          ['migrate', '--dsh-home', ws.dshHome, '--ray-home', ws.rayHome, '--profile', 'desktop', '--json'],
          { dshHome: ws.dshHome, profile: 'desktop', json: true, env },
        ),
      )
      expect(result).toBe(0)
      const parsed = JSON.parse(stdout) as {
        ok: boolean
        profilesUpdated: string[]
        migratedDatabases: Array<{ plugin: string; relativePath: string }>
      }
      expect(parsed.ok).toBe(true)
      expect(parsed.profilesUpdated).toContain('desktop')
      expect(parsed.migratedDatabases.length).toBeGreaterThanOrEqual(3)

      const policyTarget = join(ws.rayHome, 'state', 'assistant-policy', 'policy.sqlite')
      const memTarget = join(ws.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const delTarget = join(ws.rayHome, 'state', 'assistant-delivery', 'state.sqlite')
      expect(readSimpleSqliteValues(policyTarget, 'p_items')).toEqual(['policy-row-1'])
      expect(readSimpleSqliteValues(memTarget, 'm_items')).toEqual(['memory-row-1'])
      expect(readSimpleSqliteValues(delTarget, 'd_items')).toEqual(['delivery-row-1'])

      const manifest = JSON.parse(await readFile(join(ws.rayHome, 'manifest.json'), 'utf8')) as {
        databases: Record<string, { plugin: string; relativePath: string; sha256?: string; migratedFrom?: string; migratedAt?: number }>
      }
      expect(manifest.databases['assistant-policy']).toMatchObject({
        plugin: 'assistant-policy',
        relativePath: 'state/assistant-policy/policy.sqlite',
      })
      expect(typeof manifest.databases['assistant-policy']?.sha256).toBe('string')
      expect(typeof manifest.databases['assistant-policy']?.migratedAt).toBe('number')

      const updatedPatch = await readFile(profilePatchPath, 'utf8')
      expect(updatedPatch).toContain(ws.rayHome)
      expect(updatedPatch).not.toContain("dshHomePath('assistant-policy/policy.sqlite')")
    })

    it('T1-F2-02: home migrate handles nested personal-assistant config and companion SQLite files', async () => {
      const ws = await tracker.create('t1-f2-02-')
      const env = await createIsolatedRayEnv(ws)
      const cli = await loadWorkspacePackage<{
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; profile?: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      await mkdir(join(ws.dshHome, 'assistant-policy'), { recursive: true })
      await mkdir(join(ws.dshHome, 'personal-memory'), { recursive: true })
      await mkdir(join(ws.dshHome, 'personal-wiki', 'vault'), { recursive: true })
      await mkdir(join(ws.dshHome, 'assistant-automations', 'runs'), { recursive: true })
      await mkdir(join(ws.dshHome, 'assistant-verifier'), { recursive: true })
      await mkdir(join(ws.dshHome, 'profiles', 'desktop'), { recursive: true })

      seedSimpleSqlite(join(ws.dshHome, 'assistant-policy', 'policy.sqlite'), 'rows', 'pa-policy')
      seedSimpleSqlite(join(ws.dshHome, 'personal-memory', 'memory.sqlite'), 'rows', 'pa-memory')
      seedSimpleSqlite(join(ws.dshHome, 'personal-wiki', 'state.sqlite'), 'rows', 'pa-wiki')
      await writeFile(join(ws.dshHome, 'personal-wiki', 'vault', 'note.md'), '# Vault Note\n', 'utf8')
      seedSimpleSqlite(join(ws.dshHome, 'assistant-automations', 'state.sqlite'), 'rows', 'pa-auto')
      await writeFile(join(ws.dshHome, 'assistant-automations', 'runs', 'run1.json'), '{"ok":true}\n', 'utf8')
      seedSimpleSqlite(join(ws.dshHome, 'assistant-verifier', 'verifier.sqlite'), 'rows', 'ver-main')
      seedSimpleSqlite(join(ws.dshHome, 'assistant-verifier', 'verifier.sqlite.creation-reviews'), 'rows', 'ver-comp')

      const patchYaml = [
        '- id: dsh-ray-personal-assistant',
        '  name: "@dsh-ray/personal-assistant"',
        '  config:',
        '    assistantPolicy:',
        `      databasePath: ${join(ws.dshHome, 'assistant-policy', 'policy.sqlite')}`,
        '    personalMemory:',
        `      databasePath: ${join(ws.dshHome, 'personal-memory', 'memory.sqlite')}`,
        '    personalWiki:',
        `      vaultRoot: ${join(ws.dshHome, 'personal-wiki', 'vault')}`,
        `      databasePath: ${join(ws.dshHome, 'personal-wiki', 'state.sqlite')}`,
        '    assistantAutomations:',
        `      databasePath: ${join(ws.dshHome, 'assistant-automations', 'state.sqlite')}`,
        `      runsPath: ${join(ws.dshHome, 'assistant-automations', 'runs')}`,
        '- id: dsh-ray-assistant-verifier',
        '  name: "@dsh-ray/assistant-verifier"',
        '  config:',
        `    databasePath: ${join(ws.dshHome, 'assistant-verifier', 'verifier.sqlite')}`,
        '',
      ].join('\n')
      await writeFile(join(ws.dshHome, 'profiles', 'desktop', 'cordis.patch.yml'), patchYaml, 'utf8')

      const { result, stdout } = await captureStdout(() =>
        cli.runHomeCommand(
          ['migrate', '--dsh-home', ws.dshHome, '--ray-home', ws.rayHome, '--profile', 'desktop', '--json'],
          { dshHome: ws.dshHome, profile: 'desktop', json: true, env },
        ),
      )
      expect(result).toBe(0)
      const out = JSON.parse(stdout) as { ok: boolean; credentialsKeptInPlace: boolean }
      expect(out.ok).toBe(true)
      expect(out.credentialsKeptInPlace).toBe(true)

      expect(readSimpleSqliteValues(join(ws.rayHome, 'state', 'assistant-policy', 'policy.sqlite'), 'rows')).toEqual(['pa-policy'])
      expect(readSimpleSqliteValues(join(ws.rayHome, 'state', 'personal-memory', 'memory.sqlite'), 'rows')).toEqual(['pa-memory'])
      expect(readSimpleSqliteValues(join(ws.rayHome, 'state', 'personal-wiki', 'state.sqlite'), 'rows')).toEqual(['pa-wiki'])
      expect(readSimpleSqliteValues(join(ws.rayHome, 'state', 'assistant-automations', 'state.sqlite'), 'rows')).toEqual(['pa-auto'])
      expect(existsSync(join(ws.rayHome, 'state', 'personal-wiki-vault', 'note.md'))).toBe(true)
      expect(existsSync(join(ws.rayHome, 'state', 'assistant-automations', 'runs', 'run1.json'))).toBe(true)
      expect(
        readSimpleSqliteValues(
          join(ws.rayHome, 'state', 'assistant-verifier', 'verifier.sqlite.creation-reviews'),
          'rows',
        ),
      ).toEqual(['ver-comp'])
    })

    it('T1-F2-03: assistant-web-owner compileWebOwnerAutonomyGrants accepts <rayHome> state paths', async () => {
      const ws = await tracker.create('t1-f2-03-')
      const deliveryStateDir = join(ws.rayHome, 'state', 'assistant-delivery')
      await mkdir(deliveryStateDir, { recursive: true, mode: 0o700 })
      await chmod(deliveryStateDir, 0o700)
      const deliveryDbPath = join(deliveryStateDir, 'state.sqlite')
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: {
          ownerRoutes: [],
          databasePath: deliveryDbPath,
          spoolPath: join(deliveryStateDir, 'spool'),
        },
        policy: {
          rules: [
            {
              id: 'allow-pair-issue',
              effect: 'allow',
              subject: { kind: 'external', id: 'local:setup' },
              actions: ['pair.issue'],
              resource: { kind: 'message', id: 'pairing' },
              context: { initiators: ['foreground'] },
            },
            {
              id: 'allow-pair-confirm',
              effect: 'allow',
              subject: { kind: 'external', id: 'web/desktop/local/operator' },
              actions: ['pair.confirm', 'ingest'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
          ],
        },
      })
      harnesses.push(h)

      const webPrincipal = { channel: 'web' as const, account: 'desktop', tenant: 'local' as const, user: 'operator' as const }
      const webChallenge = h.delivery!.issuePairing('setup', webPrincipal)
      h.delivery!.confirmPairing({ challengeId: webChallenge.challenge.id, principal: webPrincipal, code: webChallenge.code })
      const access = (
        h.delivery as unknown as {
          bindNativeWebOwner: (
            ctx: Context,
            cfg: {
              principal: { channel: string; account: string; tenant: string; user: string }
              workspace: string
              preset: string
            },
          ) => {
            create: (opts: {
              sessionId: SessionId
              meta: { cwd: string; agentPreset: string }
            }) => Promise<{ agent: unknown; dispose: () => Promise<void> }>
          }
        }
      ).bindNativeWebOwner(h.ctx, {
        principal: webPrincipal,
        workspace: ws.workspace,
        preset: 'standard',
      })
      const webHandle = await access.create({
        sessionId: SessionId('web-owner-ray-1'),
        meta: { cwd: ws.workspace, agentPreset: 'standard' },
      })
      await webHandle.dispose()
      await chmod(deliveryDbPath, 0o600)

      const webOwner = await loadWorkspacePackage<{
        compileWebOwnerAutonomyGrants: (
          input: Record<string, unknown>,
          patchSource: string,
          effectiveSource: string,
        ) => {
          dshHome: string
          patch: string
          enabled: { memoryLearning: boolean; dreaming: string; growth: boolean }
        }
      }>('assistant-web-owner')

      const deliveryDb = join(ws.rayHome, 'state', 'assistant-delivery', 'state.sqlite')
      const effectiveSource = [
        '- id: dsh-ray-assistant-policy',
        '  name: "@dsh-ray/assistant-policy"',
        '  config:',
        `    rayHome: ${ws.rayHome}`,
        `    databasePath: ${join(ws.rayHome, 'state', 'assistant-policy', 'policy.sqlite')}`,
        '- id: dsh-ray-assistant-delivery',
        '  name: "@dsh-ray/assistant-delivery"',
        '  config:',
        `    databasePath: ${deliveryDb}`,
        `    spoolPath: ${join(ws.rayHome, 'state', 'assistant-delivery', 'spool')}`,
        '- id: dsh-ray-assistant-web-owner',
        '  name: "@dsh-ray/assistant-web-owner"',
        '  config:',
        `    workspace: ${ws.workspace}`,
        '    preset: standard',
        '- id: dsh-ray-personal-assistant',
        '  name: "@dsh-ray/personal-assistant"',
        '  config:',
        '    assistantPolicy:',
        `      rayHome: ${ws.rayHome}`,
        `      databasePath: ${join(ws.rayHome, 'state', 'assistant-policy', 'policy.sqlite')}`,
        '    personalMemory:',
        `      databasePath: ${join(ws.rayHome, 'state', 'personal-memory', 'memory.sqlite')}`,
        '    personalWiki:',
        `      vaultRoot: ${join(ws.rayHome, 'state', 'personal-wiki', 'vault')}`,
        `      databasePath: ${join(ws.rayHome, 'state', 'personal-wiki', 'state.sqlite')}`,
        '    assistantAutomations:',
        `      databasePath: ${join(ws.rayHome, 'state', 'assistant-automations', 'state.sqlite')}`,
        `      runsPath: ${join(ws.rayHome, 'state', 'assistant-automations', 'runs')}`,
        '',
      ].join('\n')

      const compiled = webOwner.compileWebOwnerAutonomyGrants(
        {
          dshHome: ws.dshHome,
          profile: 'desktop',
          workspace: ws.workspace,
          preset: 'standard',
          modelProvider: 'mock',
          modelId: 'ray-fast',
          memoryLearning: true,
          dreaming: 'enabled',
          growth: true,
        },
        '[]\n',
        effectiveSource,
      )
      expect(compiled.dshHome).toBe(ws.dshHome)
      expect(compiled.enabled).toMatchObject({ memoryLearning: true, dreaming: 'enabled', growth: true })
      expect(compiled.patch).toContain(ws.rayHome)
    })

    it('T1-F2-04: lifecycle-config validateLifecycleConfig accepts <rayHome> storage paths while preserving credential DSH_HOME lock', async () => {
      const ws = await tracker.create('t1-f2-04-')
      const contract = await loadWorkspacePackage<{
        isWithinAllowedHomes: (candidatePath: string, dshHome: string | null, rayHome?: string | null) => boolean
      }>('assistant-growth-contract')
      expect(contract.isWithinAllowedHomes(join(ws.rayHome, 'state', 'delivery.sqlite'), ws.dshHome, ws.rayHome)).toBe(true)

      const lifecycleMod = (await import(
        pathToFileURL(join(repoRoot, 'scripts', 'install', 'lifecycle-config.mjs')).href
      )) as {
        validateLifecycleConfig: (
          source: string,
          opts: { dshHome: string; rayHome?: string },
        ) => Promise<void>
      }

      const yamlProfile = [
        '- id: dsh-ray-assistant-delivery',
        '  name: "@dsh-ray/assistant-delivery"',
        '  config:',
        `    databasePath: ${join(ws.rayHome, 'state', 'assistant-delivery', 'state.sqlite')}`,
        `    spoolPath: ${join(ws.rayHome, 'state', 'assistant-delivery', 'spool')}`,
        '- id: dsh-ray-credentials-keychain',
        '  name: "@dsh-ray/credentials-keychain"',
        '  config:',
        `    databasePath: ${join(ws.dshHome, 'credentials-keychain', 'keychain.sqlite')}`,
        '',
      ].join('\n')

      await expect(
        lifecycleMod.validateLifecycleConfig(yamlProfile, { dshHome: ws.dshHome, rayHome: ws.rayHome }),
      ).resolves.toBeUndefined()
    })

    it('T1-F2-05: core plugin cordis.patch.yml files omit hardcoded dshHomePath databasePath and default runtime DBs into <rayHome>/state', async () => {
      const coreSlugs = [
        'assistant-delivery',
        'personal-memory',
        'assistant-goals',
        'assistant-evaluation',
        'assistant-evolution',
        'assistant-work-items',
        'assistant-proactive',
        'assistant-association',
        'plugin-control-plane',
      ]
      for (const slug of coreSlugs) {
        const patch = await readCordisPatch(slug)
        expect(patch.raw, `${slug}/cordis.patch.yml must not hardcode dshHomePath databasePath`).not.toMatch(
          /(?:databasePath|spoolPath):[^\n]*dshHomePath\('/u,
        )
      }

      const ws = await tracker.create('t1-f2-05-')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')
      const memMod = await loadWorkspacePackage<{
        PersonalMemoryService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('personal-memory')

      await withEnvOverrides({ HOME: ws.root, RAY_HOME: ws.rayHome, DSH_HOME: ws.dshHome }, async () => {
        const ctx = new Context()
        contexts.push(ctx)
        await ctx.plugin(policyMod.AssistantPolicyService as never, { rayHome: ws.rayHome } as never)
        const policy = ctx.get('assistantPolicy' as never) as AssistantPolicyService | undefined
        await policy?.raySelf?.whenReady()
        await ctx.plugin(memMod.PersonalMemoryService as never, {} as never)

        expect(existsSync(join(ws.rayHome, 'state', 'assistant-policy', 'policy.sqlite'))).toBe(true)
        expect(existsSync(join(ws.rayHome, 'state', 'personal-memory', 'memory.sqlite'))).toBe(true)
      })
    })
  })

  // =========================================================================
  // Feature 3: <rayHome> Open Evolution Default Switch
  // =========================================================================
  describe('Feature 3: <rayHome> Open Evolution Default Switch', () => {
    it('T1-F3-01: dsh-ray install defaults to <rayHome> initialization and does not pass or require --legacy-rsi-source', async () => {
      const ws = await tracker.create('t1-f3-01-')
      const cli = await loadWorkspacePackage<{
        runInstall: (options: {
          mode: 'local' | 'npm'
          localRepositoryRoot?: string
          releaseRef: string
          passthrough: readonly string[]
          dshHome?: string
          executor: {
            download: (url: string) => Promise<string>
            runInherited: (
              command: string,
              args: readonly string[],
              options: { env: NodeJS.ProcessEnv },
            ) => Promise<number>
          }
        }) => Promise<number>
      }>('cli')

      let capturedArgs: readonly string[] = []
      let capturedEnv: NodeJS.ProcessEnv = {}
      const exitCode = await withEnvOverrides({ RAY_HOME: undefined, DSH_RAY_LEGACY_RSI_SOURCE: undefined }, async () =>
        cli.runInstall({
          mode: 'local',
          localRepositoryRoot: repoRoot,
          releaseRef: 'v0.2.4',
          passthrough: ['--profile', 'desktop', '--dry-run'],
          dshHome: ws.dshHome,
          executor: {
            download: async () => '',
            runInherited: async (_cmd, args, opts) => {
              capturedArgs = args
              capturedEnv = opts.env
              return 0
            },
          },
        }),
      )

      expect(exitCode).toBe(0)
      expect(capturedArgs).not.toContain('--legacy-rsi-source')
      expect(capturedEnv['DSH_RAY_LEGACY_RSI_SOURCE']).toBeUndefined()
      expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
    })

    it('T1-F3-02: common.sh default install initializes <rayHome> and skips $DSH_HOME/rsi-sources checkout', async () => {
      const ws = await tracker.create('t1-f3-02-')
      const stubBin = join(ws.root, 'stub-bin')
      await mkdir(stubBin, { recursive: true })
      const fakeDsh = join(stubBin, 'dsh')
      await writeFile(
        fakeDsh,
        '#!/usr/bin/env bash\nif [ "${1:-}" = "--version" ]; then echo "0.2.2-rc.5"; exit 0; fi\nexit 0\n',
        'utf8',
      )
      await chmod(fakeDsh, 0o755)
      const env = await createIsolatedRayEnv(ws, {
        RAY_HOME: ws.rayHome,
        PATH: `${stubBin}:${process.env['PATH'] ?? '/usr/bin:/bin'}`,
      })

      const { stdout } = await execFileAsync(
        'bash',
        [
          join(repoRoot, 'scripts', 'install', 'install-local.sh'),
          '--dry-run',
          '--scenario',
          'supervised',
          '--profile',
          'desktop',
          '--lark',
          'skip',
          '--ray-home',
          ws.rayHome,
        ],
        { env, timeout: 10_000 },
      )
      expect(stdout).toContain('dsh-ray home init --ray-home')
      expect(stdout).not.toContain('dsh-ray-setup --install-owner')
      expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
    })

    it('T1-F3-03: PluginControlPlaneService and RayStatefulHotplugService default to <rayHome>/plugins and <rayHome>/state', async () => {
      const ws = await tracker.create('t1-f3-03-')
      const h = await createRayCordisHarness({
        workspace: ws,
        hotplug: true,
        delivery: false,
      })
      harnesses.push(h)

      const cpMod = await loadWorkspacePackage<{
        PluginControlPlaneService: new (ctx: Context, config: Record<string, unknown>) => {
          rayHotplug?: () => unknown
        }
        normalizeControlPlaneConfig: (
          input: Record<string, unknown>,
          ctx?: Context,
        ) => { catalogPath: string; statePath: string; trustPath: string }
      }>('plugin-control-plane')

      await withEnvOverrides({ HOME: ws.root, RAY_HOME: ws.rayHome, DSH_HOME: ws.dshHome }, async () => {
        const normalizedCp = cpMod.normalizeControlPlaneConfig({}, h.ctx)
        expect(normalizedCp.catalogPath).toBe(join(ws.rayHome, 'state', 'plugin-control-plane', 'catalog.json'))
        expect(normalizedCp.statePath).toBe(join(ws.rayHome, 'state', 'plugin-control-plane', 'plans'))
        expect(normalizedCp.trustPath).toBe(join(ws.rayHome, 'state', 'plugin-control-plane', 'trust.json'))
        await h.ctx.plugin(cpMod.PluginControlPlaneService as never, {} as never)
        expect(h.hotplug).toBeDefined()
        expect(h.hotplug!.dbPath).toBe(join(ws.rayHome, 'plugins', 'hotplug.sqlite'))
        expect(h.hotplug!.sourcesRoot).toBe(join(ws.rayHome, 'plugins', 'sources'))
        expect(h.hotplug!.artifactsRoot).toBe(join(ws.rayHome, 'plugins', 'artifacts'))
        expect(existsSync(join(ws.rayHome, 'state', 'plugin-control-plane', 'plans', 'control.sqlite'))).toBe(true)
        expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
      })
    })

    it('T1-F3-04: assistant-skills and assistant-evolution default state databases into <rayHome>/state without rsi-sources', async () => {
      const ws = await tracker.create('t1-f3-04-')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')
      const evalMod = await loadWorkspacePackage<{
        AssistantEvaluationService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-evaluation')
      const evoMod = await loadWorkspacePackage<{
        AssistantEvolutionService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-evolution')
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-skills')

      await withEnvOverrides({ HOME: ws.root, RAY_HOME: ws.rayHome, DSH_HOME: ws.dshHome }, async () => {
        const ctx = new Context()
        contexts.push(ctx)
        await ctx.plugin(policyMod.AssistantPolicyService as never, { rayHome: ws.rayHome } as never)
        const policy = ctx.get('assistantPolicy' as never) as AssistantPolicyService | undefined
        await policy?.raySelf?.whenReady()
        await ctx.plugin(evalMod.AssistantEvaluationService as never, {} as never)
        await ctx.plugin(evoMod.AssistantEvolutionService as never, {} as never)
        await ctx.plugin(skillsMod.AssistantSkillsService as never, {} as never)

        expect(existsSync(join(ws.rayHome, 'state', 'assistant-skills', 'skills.sqlite'))).toBe(true)
        expect(existsSync(join(ws.rayHome, 'state', 'assistant-evolution', 'evolution.sqlite'))).toBe(true)
        expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
      })
    })

    it('T1-F3-05: [UNFIXED_R1_GAP #3a] assistant-growth-driver defaults to <rayHome> open evolution without requiring git repository', async () => {
      const ws = await tracker.create('t1-f3-05-')
      const h = await createRayCordisHarness({ workspace: ws, delivery: {}, hotplug: true })
      harnesses.push(h)

      const goalsMod = await loadWorkspacePackage<{
        AssistantGoalsService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-goals')
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-skills')
      const growthMod = await loadWorkspacePackage<{
        AssistantGrowthDriverService: new (ctx: Context, config: Record<string, unknown>) => {
          health: () => { outcome: string; reason: string | null }
        }
        normalizeConfig: (input?: Record<string, unknown>) => {
          enabled: boolean
          pluginSourceProposals: {
            enabled: boolean
            repository: string | null
          }
        }
      }>('assistant-growth-driver')

      await h.ctx.plugin(goalsMod.AssistantGoalsService as never, {
        databasePath: join(ws.rayHome, 'state', 'assistant-goals', 'goals.sqlite'),
      } as never)
      await h.ctx.plugin(skillsMod.AssistantSkillsService as never, {
        databasePath: join(ws.rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
      } as never)

      const driverConfig = {
        enabled: true,
        scope: {
          workspace: ws.workspace,
          preset: 'standard',
          principalId: 'web/desktop/local/operator',
          ownerRouteId: 'route-1',
        },
        pluginSourceProposals: {
          enabled: true,
        },
      }
      // R1 contract: open evolution targets <rayHome>/plugins & <rayHome>/state/skills without requiring a git repository
      const normalized = growthMod.normalizeConfig(driverConfig)
      expect(normalized.enabled).toBe(true)
      expect(normalized.pluginSourceProposals.enabled).toBe(true)
      expect(normalized.pluginSourceProposals.repository).toBeNull()

      await h.ctx.plugin(growthMod.AssistantGrowthDriverService as never, driverConfig as never)
      const driverSvc = h.ctx.get('assistantGrowthDriver' as never) as unknown as {
        health: () => { outcome: string; reason: string | null }
      } | undefined
      expect(driverSvc).toBeDefined()
      expect(driverSvc?.health()).toBeDefined()
      expect(driverSvc?.health().outcome).not.toBe('failed')
      expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
    })
  })

  // =========================================================================
  // Feature 4: Standalone TS Plugin Build & Dep Resolution
  // =========================================================================
  describe('Feature 4: Standalone TS Plugin Build & Dep Resolution', () => {
    it('T1-F4-01: [UNFIXED_R1_GAP #4a] compiles multi-file TypeScript stateful plugin in <rayHome>/plugins and hot-loads live', async () => {
      const ws = await tracker.create('t1-f4-01-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const files = [
        {
          path: 'helper.ts',
          content: [
            'export enum Mode {',
            "  Active = 'active',",
            "  Idle = 'idle',",
            '}',
            'export interface NotePayload {',
            '  readonly label: string',
            '  readonly count: number',
            '  readonly mode: Mode',
            '}',
            'export class NoteFormatter {',
            '  constructor(private readonly prefix: string) {}',
            '  format(payload: NotePayload): string {',
            '    return `${this.prefix}:${payload.label}:${payload.count}:${payload.mode}`',
            '  }',
            '}',
            'export function formatNote(payload: NotePayload): string {',
            "  return new NoteFormatter('ts').format(payload)",
            '}',
            '',
          ].join('\n'),
        },
        {
          path: 'index.ts',
          content: [
            "import { type Context, Service } from '@deepseek-ai/cordis'",
            "import { formatNote, Mode, type NotePayload } from './helper.ts'",
            'export default class RayTsNoteService extends Service {',
            "  constructor(ctx: Context, public readonly tag = 'v1') {",
            "    super(ctx, 'rayTsNote')",
            '  }',
            '  render(label: string, count: number): string {',
            '    const p: NotePayload = { label, count, mode: Mode.Active }',
            '    return `${this.tag}:${formatNote(p)}`',
            '  }',
            '}',
            '',
          ].join('\n'),
        },
      ]

      const stage = await h.hotplug!.stageAndTrialPlugin({
        slug: 'ts-notes',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.ts',
        files,
      })
      expect(stage.ok).toBe(true)
      expect(stage.trialFiberDisposed).toBe(true)
      expect(stage.revision?.artifactDir).toBeDefined()

      const artifactFiles = await readdir(stage.revision!.artifactDir)
      expect(artifactFiles.some(f => f === 'index.js' || f === 'index.mjs')).toBe(true)
      expect(artifactFiles.some(f => f === 'helper.js' || f === 'helper.mjs')).toBe(true)

      const promote = await h.hotplug!.promotePluginLive({
        slug: 'ts-notes',
        version: '1.0.0',
      })
      expect(promote.ok).toBe(true)
      expect(promote.promoted).toBe(true)

      const svc = h.ctx.get('rayTsNote' as never, false) as { render: (l: string, c: number) => string } | undefined
      expect(svc).toBeDefined()
      expect(svc!.render('alpha', 3)).toBe('v1:ts:alpha:3:active')
    })

    it('T1-F4-02: [UNFIXED_R1_GAP #4b] resolves Host peer (@deepseek-ai/cordis) for plugin located in isolated <rayHome> outside monorepo', async () => {
      const ws = await tracker.create('t1-f4-02-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      // ws.rayHome is under /data00/... completely outside repoRoot
      expect(ws.rayHome.startsWith(repoRoot)).toBe(false)

      const stage = await h.hotplug!.stageAndTrialPlugin({
        slug: 'peer-cordis-test',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.mjs',
        files: [
          {
            path: 'index.mjs',
            content: createProviderServicePluginSource('rayPeerCordis', 'peer-ok'),
          },
        ],
      })
      expect(stage.ok).toBe(true)
      const promote = await h.hotplug!.promotePluginLive({ slug: 'peer-cordis-test', version: '1.0.0' })
      expect(promote.promoted).toBe(true)

      const svc = h.ctx.get('rayPeerCordis' as never, false) as { version: () => string } | undefined
      expect(svc?.version()).toBe('peer-ok')

      // Verify outside Vitest/Vite workspace resolver using an isolated external node process
      const artifactDir = promote.revision!.artifactDir
      const compiledEntry = ['index.mjs', 'index.js', promote.revision!.entryFile]
        .map(file => join(artifactDir, file))
        .find(candidate => existsSync(candidate) && (candidate.endsWith('.mjs') || candidate.endsWith('.js')))
      expect(compiledEntry).toBeDefined()

      const childEnv = await createIsolatedRayEnv(ws)
      const childScript = [
        "import { pathToFileURL } from 'node:url';",
        'const mod = await import(pathToFileURL(process.argv[1]).href);',
        'const Ctor = mod.default;',
        "if (typeof Ctor !== 'function') throw new Error('expected default Service class');",
        'console.log(JSON.stringify({ ok: true, name: Ctor.name }));',
      ].join(' ')
      const childRes = await execFileAsync(
        process.execPath,
        ['--input-type=module', '-e', childScript, compiledEntry!],
        { cwd: ws.root, env: childEnv, timeout: 10_000 },
      )
      const childOut = JSON.parse(childRes.stdout.trim()) as { ok: boolean; name: string }
      expect(childOut.ok).toBe(true)
      expect(childOut.name).toBe('rayPeerCordisImpl')
    })

    it('T1-F4-03: [UNFIXED_R1_GAP #4b] resolves third-party dependency under pnpm isolated node_modules layout outside monorepo', async () => {
      const ws = await tracker.create('t1-f4-03-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      // Construct a realistic pnpm isolated store layout inside an external prefix
      const storePkgDir = join(ws.root, 'pnpm-prefix', 'node_modules', '.pnpm', 'tiny-calc@1.2.3', 'node_modules', 'tiny-calc')
      const hoistedLinkParent = join(ws.root, 'pnpm-prefix', 'node_modules')
      await mkdir(storePkgDir, { recursive: true })
      await writeFile(
        join(storePkgDir, 'package.json'),
        JSON.stringify({ name: 'tiny-calc', version: '1.2.3', type: 'module', main: './index.mjs' }),
        'utf8',
      )
      await writeFile(join(storePkgDir, 'index.mjs'), 'export const addTen = (n) => n + 10;\n', 'utf8')
      await symlink(storePkgDir, join(hoistedLinkParent, 'tiny-calc'))

      const stage = await h.hotplug!.stageAndTrialPlugin({
        slug: 'pnpm-dep-plugin',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.mjs',
        files: [
          {
            path: 'package.json',
            content: JSON.stringify({
              name: '@ray-self/pnpm-dep-plugin',
              version: '1.0.0',
              type: 'module',
              main: './index.mjs',
              dependencies: {
                'tiny-calc': `file:${join(hoistedLinkParent, 'tiny-calc')}`,
              },
            }),
          },
          {
            path: 'index.mjs',
            content: [
              "import { addTen } from 'tiny-calc'",
              'export const name = "pnpm-dep-plugin"',
              'export function apply(ctx) {',
              "  ctx.provide('rayPnpmDep', { compute: (x) => addTen(x) })",
              '}',
              '',
            ].join('\n'),
          },
        ],
      })
      expect(stage.ok).toBe(true)
      const promote = await h.hotplug!.promotePluginLive({ slug: 'pnpm-dep-plugin', version: '1.0.0' })
      expect(promote.promoted).toBe(true)

      const svc = h.ctx.get('rayPnpmDep' as never, false) as { compute: (n: number) => number } | undefined
      expect(svc?.compute(5)).toBe(15)
    })

    it('T1-F4-04: promotes tool plugin via ray_plugin_stage_trial and ray_plugin_promote tools in owner session without Host restart', async () => {
      const ws = await tracker.create('t1-f4-04-')
      const h = await createRayCordisHarness({
        workspace: ws,
        hotplug: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      harnesses.push(h)

      const sid = SessionId('owner-hotplug-tools')
      h.policy?.raySelf?.setSessionRole(String(sid), 'front-consciousness')
      const { agent } = await h.ctx.agents.create({
        sessionId: sid,
        meta: { cwd: ws.workspace, agentPreset: 'standard' },
      })

      const toolFiles = [
        {
          path: 'index.mjs',
          content: [
            'export const inject = ["tools"]',
            'export function apply(ctx) {',
            '  const d = ctx.tools.register({',
            '    name: "custom_echo",',
            '    description: "Echo input",',
            '    parameters: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },',
            '    output: {',
            '      schema: { type: "object", properties: { echoed: { type: "string" } } },',
            '      render: (_args, value) => [{ type: "text", text: JSON.stringify(value) }],',
            '    },',
            '    execute: async (args) => ({ echoed: args.text }),',
            '  })',
            '  ctx.effect(() => d)',
            '}',
            '',
          ].join('\n'),
        },
      ]

      const stageRes = await execE2eTool(h, agent, 'ray_plugin_stage_trial', {
        slug: 'custom-echo-plugin',
        version: '1.0.0',
        kind: 'tool',
        entry_file: 'index.mjs',
        files_json: JSON.stringify(toolFiles),
        reason: 'add echo tool',
      })
      expect(stageRes.isError, stageRes.text).toBe(false)

      const promoteRes = await execE2eTool(h, agent, 'ray_plugin_promote', {
        slug: 'custom-echo-plugin',
        version: '1.0.0',
        reason: 'go live',
      })
      expect(promoteRes.isError).toBe(false)

      const listRes = await execE2eTool(h, agent, 'ray_plugin_list', {})
      expect(listRes.isError).toBe(false)

      const echoRes = await execE2eTool(h, agent, 'custom_echo', { text: 'hello-ray' })
      expect(echoRes.isError, echoRes.text).toBe(false)
      expect(echoRes.text).toContain('hello-ray')

      expect(h.hotplug!.confirmObservedPlugin('custom-echo-plugin')).toBe(true)
      const listed = h.hotplug!.listPlugins()
      expect(listed.find(p => p.slug === 'custom-echo-plugin')?.status).toBe('active')
    })

    it('T1-F4-05: auto-rolls back failing v2 live upgrade to previous immutable v1 artifact without Host restart', async () => {
      const ws = await tracker.create('t1-f4-05-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const v1 = [
        {
          path: 'index.mjs',
          content: 'export function apply(ctx) { ctx.provide("rayUpgradeSvc", { ver: () => "v1" }) }\n',
        },
      ]
      const v2 = [
        {
          path: 'index.mjs',
          content: 'export function apply(ctx) { ctx.provide("rayUpgradeSvc", { ver: () => "v2" }) }\n',
        },
      ]

      expect((await h.hotplug!.stageAndTrialPlugin({ slug: 'upg-svc', version: '1.0.0', kind: 'service', files: v1 })).ok).toBe(true)
      expect((await h.hotplug!.promotePluginLive({ slug: 'upg-svc', version: '1.0.0' })).promoted).toBe(true)
      expect(h.hotplug!.confirmObservedPlugin('upg-svc')).toBe(true)

      expect((await h.hotplug!.stageAndTrialPlugin({ slug: 'upg-svc', version: '2.0.0', kind: 'service', files: v2 })).ok).toBe(true)
      const promoteV2 = await h.hotplug!.promotePluginLive({
        slug: 'upg-svc',
        version: '2.0.0',
        observationProbe: () => ({ ok: false, reason: 'regression' }),
      })
      expect(promoteV2.promoted).toBe(false)
      expect(promoteV2.rolledBack).toBe(true)
      expect(promoteV2.restoredVersion).toBe('1.0.0')

      const svc = h.ctx.get('rayUpgradeSvc' as never, false) as { ver: () => string } | undefined
      expect(svc?.ver()).toBe('v1')
      const bio = await readFile(join(ws.rayHome, 'self', 'autobiography.jsonl'), 'utf8')
      expect(bio).toContain('rollback')
    })
  })

  // =========================================================================
  // Feature 5: Cold-Restart Auto-Mount from hotplug.sqlite
  // =========================================================================
  describe('Feature 5: Cold-Restart Auto-Mount from hotplug.sqlite', () => {
    it('T1-F5-01: [UNFIXED_R1_GAP #5a] cold restart auto-mounts active plugin from hotplug.sqlite', async () => {
      const ws = await tracker.create('t1-f5-01-')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'cold-active',
        version: '1.0.0',
        kind: 'service',
        files: [
          {
            path: 'index.mjs',
            content: 'export function apply(ctx) { ctx.provide("rayColdActive", { ping: () => "alive-1" }) }\n',
          },
        ],
      })
      await h1.hotplug!.promotePluginLive({ slug: 'cold-active', version: '1.0.0' })
      expect(h1.hotplug!.confirmObservedPlugin('cold-active')).toBe(true)

      const h2 = await h1.restartHarness()
      const svc = h2.ctx.get('rayColdActive' as never, false) as { ping: () => string } | undefined
      expect(svc?.ping()).toBe('alive-1')
      const entry = h2.hotplug!.listPlugins().find(p => p.slug === 'cold-active')
      expect(entry).toMatchObject({ status: 'active', liveMounted: true, activeVersion: '1.0.0' })
    })

    it('T1-F5-02: [UNFIXED_R1_GAP #5a] cold restart auto-mounts observing plugin from hotplug.sqlite', async () => {
      const ws = await tracker.create('t1-f5-02-')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'cold-observing',
        version: '1.0.0',
        kind: 'service',
        files: [
          {
            path: 'index.mjs',
            content: 'export function apply(ctx) { ctx.provide("rayColdObserving", { ok: true }) }\n',
          },
        ],
      })
      const p = await h1.hotplug!.promotePluginLive({ slug: 'cold-observing', version: '1.0.0' })
      expect(p.promoted).toBe(true)

      const h2 = await h1.restartHarness()
      expect(h2.ctx.get('rayColdObserving' as never, false)).toBeDefined()
      const entry = h2.hotplug!.listPlugins().find(p2 => p2.slug === 'cold-observing')
      expect(entry).toMatchObject({ status: 'observing', liveMounted: true })
    })

    it('T1-F5-03: [UNFIXED_R1_GAP #5b] cold restart defers mounting [iff] requiredServices plugin until dependency registers', async () => {
      const ws = await tracker.create('t1-f5-03-')
      const h1 = await createRayCordisHarness({
        workspace: ws,
        hotplug: true,
        beforeAgentLoop: boot => {
          boot.ctx.provide('bridgeHardware' as never, { ready: true } as never)
        },
      })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'cold-iff',
        version: '1.0.0',
        kind: 'service',
        precondition: { requiredServices: ['bridgeHardware'], iffNote: 'needs hardware bridge' },
        files: [
          {
            path: 'index.mjs',
            content: 'export function apply(ctx) { ctx.provide("rayColdIff", { mounted: true }) }\n',
          },
        ],
        trialSetup: trialCtx => {
          trialCtx.provide('bridgeHardware' as never, { ready: true } as never)
        },
      })
      expect((await h1.hotplug!.promotePluginLive({ slug: 'cold-iff', version: '1.0.0' })).promoted).toBe(true)
      h1.hotplug!.confirmObservedPlugin('cold-iff')

      const h2 = await h1.restartHarness({ beforeAgentLoop: () => {} })
      expect(h2.ctx.get('rayColdIff' as never, false)).toBeUndefined()

      h2.ctx.provide('bridgeHardware' as never, { ready: true } as never)
      await waitUntil(
        't1-f5-03-deferred-cold-mount',
        () => h2.ctx.get('rayColdIff' as never, false) !== undefined,
      )
      expect(h2.ctx.get('rayColdIff' as never, false)).toBeDefined()
    })

    it('T1-F5-04: [UNFIXED_R1_GAP #5a] cold restart mounts multiple persisted active/observing plugins and restores capabilities in manifest', async () => {
      const ws = await tracker.create('t1-f5-04-')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'plugin-a',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayPlugA", { v: 1 }) }\n' }],
      })
      await h1.hotplug!.promotePluginLive({ slug: 'plugin-a', version: '1.0.0' })
      h1.hotplug!.confirmObservedPlugin('plugin-a')

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'plugin-b',
        version: '2.1.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayPlugB", { v: 2 }) }\n' }],
      })
      await h1.hotplug!.promotePluginLive({ slug: 'plugin-b', version: '2.1.0' })

      const db = new DatabaseSync(join(ws.rayHome, 'plugins', 'hotplug.sqlite'), { readOnly: true })
      try {
        const rows = db.prepare('SELECT slug, status FROM ray_hotplug_plugins ORDER BY slug ASC').all() as Array<{
          slug: string
          status: string
        }>
        expect(rows).toEqual([
          { slug: 'plugin-a', status: 'active' },
          { slug: 'plugin-b', status: 'observing' },
        ])
      } finally {
        db.close()
      }

      const h2 = await h1.restartHarness()
      expect(h2.ctx.get('rayPlugA' as never, false)).toBeDefined()
      expect(h2.ctx.get('rayPlugB' as never, false)).toBeDefined()
      const caps = h2.policy!.raySelf!.snapshot().manifest.capabilities
      expect(caps['plugin:plugin-a']?.active).toBe(true)
      expect(caps['plugin:plugin-b']?.active).toBe(true)
    })

    it('T1-F5-05: [UNFIXED_R1_GAP #5a] cold-restarted plugin remains cleanly rollbackable via 1-turn /veto', async () => {
      const ws = await tracker.create('t1-f5-05-')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'cold-veto',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayColdVeto", { ok: true }) }\n' }],
      })
      await h1.hotplug!.promotePluginLive({ slug: 'cold-veto', version: '1.0.0' })
      h1.hotplug!.confirmObservedPlugin('cold-veto')

      const h2 = await h1.restartHarness()
      expect(h2.ctx.get('rayColdVeto' as never, false)).toBeDefined()

      const vetoRes = await h2.policy!.raySelf!.vetoByOwner({
        targetCapabilityId: 'plugin:cold-veto',
        reason: 'veto after restart',
        ownerProof: 'owner:t1-f5-05',
      })
      expect(vetoRes.ok).toBe(true)
      expect(h2.ctx.get('rayColdVeto' as never, false)).toBeUndefined()

      const db = new DatabaseSync(join(ws.rayHome, 'plugins', 'hotplug.sqlite'), { readOnly: true })
      try {
        const row = db.prepare('SELECT status FROM ray_hotplug_plugins WHERE slug = ?').get('cold-veto') as
          | { status: string }
          | undefined
        expect(row?.status).toBe('rolled_back')
      } finally {
        db.close()
      }
    })
  })

  // =========================================================================
  // Feature 6: importClone Live Reopen & Reload
  // =========================================================================
  describe('Feature 6: importClone Live Reopen & Reload', () => {
    it('T1-F6-01: exportClone -> importClone transfers self, autobiography, memories, and missingCredentials checklist to new disk', async () => {
      const wsA = await tracker.create('t1-f6-01-a-')
      const wsB = await tracker.create('t1-f6-01-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hA, hB)

      hA.policy!.raySelf!.evolveSelfModel({ name: '星澜', reason: 'rename on machine A' })
      hA.policy!.raySelf!.registerCredentialHandles([
        { id: 'lark-secret', service: 'lark', label: 'Lark App Secret', required: true },
      ])

      const cloneDir = join(wsA.artifactsDir, 'ray-clone-export')
      const exported = hA.policy!.raySelf!.exportClone(cloneDir)
      expect(exported.ok).toBe(true)
      expect(exported.credentialsExcluded).toBe(true)

      const imported = hB.policy!.raySelf!.importClone(cloneDir)
      expect(imported.ok).toBe(true)
      expect(imported.rayId).toBe(exported.rayId)
      expect(imported.name).toBe('星澜')
      expect(imported.missingCredentials.some(c => c.id === 'lark-secret')).toBe(true)

      const bioB = await readFile(join(wsB.rayHome, 'self', 'autobiography.jsonl'), 'utf8')
      expect(bioB).toContain('rename on machine A')
      expect(bioB).toContain('migration')
    })

    it('T1-F6-02: [UNFIXED_R1_GAP #6a] importClone reopens live SQLite handles (energy.sqlite, episodes.sqlite) so live queries read imported state', async () => {
      const wsA = await tracker.create('t1-f6-02-a-')
      const wsB = await tracker.create('t1-f6-02-b-')
      const hA = await createRayCordisHarness({ workspace: wsA, personalMemory: true })
      const hB = await createRayCordisHarness({ workspace: wsB, personalMemory: true })
      harnesses.push(hA, hB)

      const sessA = hA.ctx.sessions.create(SessionId('sess-a-1'), { meta: { cwd: wsA.workspace, agentPreset: 'standard' } })
      hA.policy!.raySelf!.setSessionRole('sess-a-1', 'front-consciousness')
      hA.policy!.raySelf!.tryConsumeFreeEnergy(1_234, 'e2e-clone-energy', 'sess-a-1')
      appendE2eTurn(sessA, 1, '机器A秘密关键词-X99', '收到 X99')
      await hA.ctx.sessionPersistence.flush()

      const cloneDir = join(wsA.artifactsDir, 'clone-live-sqlite')
      hA.policy!.raySelf!.exportClone(cloneDir)

      // Trigger open handles on B before import
      expect(hB.policy!.raySelf!.energySnapshot().freeTokensUsed).toBe(0)
      expect(hB.personalMemory!.episodicRuntime()!.recall({ query: 'X99' }).turns).toHaveLength(0)

      hB.policy!.raySelf!.importClone(cloneDir)

      expect(hB.policy!.raySelf!.energySnapshot().freeTokensUsed).toBe(1_234)
      const recalled = hB.personalMemory!.episodicRuntime()!.recall({ query: 'X99' })
      expect(recalled.turns.some(t => t.text.includes('X99'))).toBe(true)

      // Subsequent writes on B must succeed against the reopened energy.sqlite
      hB.policy!.raySelf!.tryConsumeFreeEnergy(100, 'e2e-after-clone', 'sess-b-after')
      expect(hB.policy!.raySelf!.energySnapshot().freeTokensUsed).toBe(1_334)
    })

    it('T1-F6-03: [UNFIXED_R1_GAP #6b] importClone reloads hotplug.sqlite and live-mounts imported plugins while disposing replaced ones', async () => {
      const wsA = await tracker.create('t1-f6-03-a-')
      const wsB = await tracker.create('t1-f6-03-b-')
      const hA = await createRayCordisHarness({ workspace: wsA, hotplug: true })
      const hB = await createRayCordisHarness({ workspace: wsB, hotplug: true })
      harnesses.push(hA, hB)

      await hA.hotplug!.stageAndTrialPlugin({
        slug: 'cloned-svc',
        version: '2.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayClonedSvc", { ver: "2.0.0" }) }\n' }],
      })
      await hA.hotplug!.promotePluginLive({ slug: 'cloned-svc', version: '2.0.0' })
      hA.hotplug!.confirmObservedPlugin('cloned-svc')

      await hB.hotplug!.stageAndTrialPlugin({
        slug: 'old-svc',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayOldSvc", { ver: "1.0.0" }) }\n' }],
      })
      await hB.hotplug!.promotePluginLive({ slug: 'old-svc', version: '1.0.0' })
      expect(hB.ctx.get('rayOldSvc' as never, false)).toBeDefined()

      const cloneDir = join(wsA.artifactsDir, 'clone-hotplug')
      hA.policy!.raySelf!.exportClone(cloneDir)
      hB.policy!.raySelf!.importClone(cloneDir)

      await Promise.resolve()
      expect(hB.ctx.get('rayOldSvc' as never, false)).toBeUndefined()
      expect(hB.ctx.get('rayClonedSvc' as never, false)).toBeUndefined()
      expect(hB.hotplug!.listPlugins().some(p => p.slug === 'cloned-svc' && p.status === 'quarantined' && !p.liveMounted)).toBe(true)

      const rv = await hB.hotplug!.reverifyQuarantinedPlugin('cloned-svc')
      expect(rv.ok && rv.promoted, rv.reason).toBe(true)
      const mounted = hB.ctx.get('rayClonedSvc' as never, false) as { ver: string } | undefined
      expect(mounted?.ver).toBe('2.0.0')
      expect(hB.hotplug!.listPlugins().some(p => p.slug === 'cloned-svc' && p.liveMounted)).toBe(true)
    })

    it('T1-F6-04: ownerConsole.importRayHome and ray_home_import tool import clone and report missingCredentials', async () => {
      const wsA = await tracker.create('t1-f6-04-a-')
      const wsB = await tracker.create('t1-f6-04-b-')
      const wsC = await tracker.create('t1-f6-04-c-')
      const driverC = createDeliveryToolDriver()
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB, ownerConsole: true, delivery: false })
      const hC = await createRayCordisHarness({
        workspace: wsC,
        llmStream: driverC.llmStream,
        delivery: {
          ownerRoutes: [],
        },
        policy: {
          toolDefaultEffect: 'allow',
          rules: [
            {
              id: 'allow-pair-issue',
              effect: 'allow',
              subject: { kind: 'external', id: 'local:test' },
              actions: ['pair.issue'],
              resource: { kind: 'message', id: 'pairing' },
              context: { initiators: ['foreground'] },
            },
            {
              id: 'allow-pair-confirm',
              effect: 'allow',
              subject: { kind: 'external', id: 'lark/bot-1/t/owner' },
              actions: ['pair.confirm', 'ingest'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
            {
              id: 'allow-reply-owner',
              effect: 'allow',
              subject: { kind: 'agent', id: 'standard', workspace: wsC.workspace, principal: 'lark/bot-1/t/owner' },
              actions: ['reply'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external', 'foreground'] },
            },
          ],
        },
      })
      harnesses.push(hA, hB, hC)

      hA.policy!.raySelf!.evolveSelfModel({ name: '迁羽', reason: 'identity before clone' })
      hA.policy!.raySelf!.registerCredentialHandles([
        { id: 'feishu-token', service: 'feishu', label: 'Feishu Token', required: true },
      ])
      const rayIdA = hA.policy!.raySelf!.snapshot().selfModel.rayId
      const cloneDir = join(wsA.artifactsDir, 'clone-oc-tool')
      hA.policy!.raySelf!.exportClone(cloneDir)

      const oc = hB.ownerConsole as unknown as {
        importRayHome: (sourceDir: string) => Promise<{ applied: boolean; note: string }>
      }
      const ocRes = await oc.importRayHome(cloneDir)
      expect(ocRes.applied).toBe(true)
      expect(ocRes.note).toContain('迁羽')
      expect(ocRes.note).toMatch(/feishu-token|Feishu Token/i)
      expect(hB.policy!.raySelf!.snapshot().selfModel.rayId).toBe(rayIdA)

      const ownerPrincipal = { channel: 'lark' as const, account: 'bot-1', tenant: 't', user: 'owner' }
      const ch = hC.delivery!.issuePairing('test', ownerPrincipal)
      hC.delivery!.confirmPairing({ challengeId: ch.challenge.id, principal: ownerPrincipal, code: ch.code })
      const toolRes = await driverC.invoke(hC, ownerPrincipal, 'dm-1', 'ray_home_import', { source_dir: cloneDir })
      expect(toolRes.isError, toolRes.text).toBe(false)
      expect(hC.policy!.raySelf!.snapshot().selfModel.rayId).toBe(rayIdA)
    })

    it('T1-F6-05: dsh-ray home export and home import CLI round-trip preserves identity and RayHomeDatabaseEntry manifest', async () => {
      const wsA = await tracker.create('t1-f6-05-a-')
      const wsB = await tracker.create('t1-f6-05-b-')
      const envA = await createIsolatedRayEnv(wsA)
      const envB = await createIsolatedRayEnv(wsB)
      const cli = await loadWorkspacePackage<{
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      expect(
        (await captureStdout(() => cli.runHomeCommand(['init', '--json'], { dshHome: wsA.dshHome, json: true, env: envA })))
          .result,
      ).toBe(0)
      expect(
        (await captureStdout(() => cli.runHomeCommand(['init', '--json'], { dshHome: wsB.dshHome, json: true, env: envB })))
          .result,
      ).toBe(0)

      const cloneDir = join(wsA.artifactsDir, 'cli-clone-export')
      const exp = await captureStdout(() =>
        cli.runHomeCommand(['export', '--ray-home', wsA.rayHome, '--output', cloneDir, '--json'], {
          dshHome: wsA.dshHome,
          json: true,
          env: envA,
        }),
      )
      expect(exp.result).toBe(0)

      const imp = await captureStdout(() =>
        cli.runHomeCommand(['import', '--ray-home', wsB.rayHome, '--source', cloneDir, '--json'], {
          dshHome: wsB.dshHome,
          json: true,
          env: envB,
        }),
      )
      expect(imp.result).toBe(0)

      const selfA = JSON.parse(await readFile(join(wsA.rayHome, 'self', 'self-model.json'), 'utf8')) as { rayId: string }
      const selfB = JSON.parse(await readFile(join(wsB.rayHome, 'self', 'self-model.json'), 'utf8')) as { rayId: string }
      const manifestB = JSON.parse(await readFile(join(wsB.rayHome, 'manifest.json'), 'utf8')) as { protocol: string }
      expect(selfB.rayId).toBe(selfA.rayId)
      expect(manifestB.protocol).toBe('ray-home/manifest/v1')
    })
  })

  // =========================================================================
  // Feature 7: importTeachingPack Full Activation
  // =========================================================================
  describe('Feature 7: importTeachingPack Full Activation', () => {
    it('T1-F7-01: [UNFIXED_R1_GAP #7a] importTeachingPack verifies and live-mounts taught plugin onto recipient Context without restart', async () => {
      const wsA = await tracker.create('t1-f7-01-a-')
      const wsB = await tracker.create('t1-f7-01-b-')
      const hA = await createRayCordisHarness({ workspace: wsA, hotplug: true })
      const hB = await createRayCordisHarness({ workspace: wsB, hotplug: true })
      harnesses.push(hA, hB)

      hB.policy!.raySelf!.evolveSelfModel({ name: '青鸾', reason: 'recipient identity' })

      await hA.hotplug!.stageAndTrialPlugin({
        slug: 'taught-svc',
        version: '2.0.0',
        kind: 'service',
        files: [
          {
            path: 'index.mjs',
            content: 'export function apply(ctx) { ctx.provide("rayTaughtSvc", { ver: () => "2.0.0" }) }\n',
          },
        ],
      })
      await hA.hotplug!.promotePluginLive({ slug: 'taught-svc', version: '2.0.0' })
      hA.hotplug!.confirmObservedPlugin('taught-svc')

      const packDir = join(wsA.artifactsDir, 'teach-pack-plugin')
      hA.policy!.raySelf!.exportTeachingPack(packDir)

      const res = await hB.policy!.raySelf!.importTeachingPack(packDir)
      expect(res.identityPreserved).toBe(true)
      expect(res.recipientName).toBe('青鸾')
      expect(res.verifiedPlugins).toContain('plugin:taught-svc')

      // Must be immediately live-mounted on recipient ctx without restart
      const mounted = hB.ctx.get('rayTaughtSvc' as never, false) as { ver: () => string } | undefined
      expect(mounted?.ver()).toBe('2.0.0')
      const listed = hB.hotplug!.listPlugins().find(p => p.slug === 'taught-svc')
      expect(listed?.liveMounted).toBe(true)
      expect(listed?.provenance?.origin).toBe('taught')
    })

    it('T1-F7-02: [UNFIXED_R1_GAP #7b] importTeachingPack activates taught skills into live recipient <rayHome>/state/skills and preserves newer local versions', async () => {
      const wsA = await tracker.create('t1-f7-02-a-')
      const wsB = await tracker.create('t1-f7-02-b-')
      const driverB = createDeliveryToolDriver()
      const hA = await createRayCordisHarness({ workspace: wsA, hotplug: true })
      const hB = await createRayCordisHarness({
        workspace: wsB,
        llmStream: driverB.llmStream,
        approvalPolicy: 'never',
        delivery: { ownerRoutes: [] },
        hotplug: true,
        beforeAgentLoop: async boot => {
          const { default: SkillRegistry } = await import('@deepseek-ai/dsh-skill')
          await boot.ctx.plugin(SkillRegistry)
        },
        policy: {
          toolDefaultEffect: 'allow',
          rules: [
            {
              id: 'allow-pair-issue',
              effect: 'allow',
              subject: { kind: 'external', id: 'local:test' },
              actions: ['pair.issue'],
              resource: { kind: 'message', id: 'pairing' },
              context: { initiators: ['foreground'] },
            },
            {
              id: 'allow-pair-confirm',
              effect: 'allow',
              subject: { kind: 'external', id: 'lark/bot-1/t/owner' },
              actions: ['pair.confirm', 'ingest'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
            {
              id: 'allow-reply-owner',
              effect: 'allow',
              subject: { kind: 'agent', id: 'standard', workspace: wsB.workspace, principal: 'lark/bot-1/t/owner' },
              actions: ['reply'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external', 'foreground'] },
            },
            {
              id: 'allow-skills-inspect',
              effect: 'allow',
              subject: { kind: 'agent', id: 'standard', workspace: wsB.workspace, principal: 'lark/bot-1/t/owner' },
              actions: ['inspect'],
              resource: { kind: 'evolution', id: 'verified-workflows' },
              context: { initiators: ['external', 'foreground'] },
            },
          ],
        },
      })
      harnesses.push(hA, hB)

      const skillA1 = join(wsA.rayHome, 'state', 'skills', 'skill-alpha')
      const skillA2 = join(wsA.rayHome, 'state', 'skills', 'skill-beta')
      await mkdir(skillA1, { recursive: true })
      await mkdir(skillA2, { recursive: true })
      await writeFile(
        join(skillA1, 'SKILL.md'),
        ['---', 'name: skill-alpha', 'description: Skill Alpha v2', '---', '# Skill Alpha v2', ''].join('\n'),
        'utf8',
      )
      await writeFile(join(skillA1, 'skill.json'), JSON.stringify({ version: '2.0.0' }), 'utf8')
      await writeFile(
        join(skillA2, 'SKILL.md'),
        ['---', 'name: skill-beta', 'description: Skill Beta v1', '---', '# Skill Beta v1', ''].join('\n'),
        'utf8',
      )
      await writeFile(join(skillA2, 'skill.json'), JSON.stringify({ version: '1.0.0' }), 'utf8')
      hA.policy!.raySelf!.registerCapability('skill:skill-alpha', {
        kind: 'skill',
        version: '2.0.0',
        active: true,
        provenance: { origin: 'self' },
      })
      hA.policy!.raySelf!.registerCapability('skill:skill-beta', {
        kind: 'skill',
        version: '1.0.0',
        active: true,
        provenance: { origin: 'self' },
      })

      const skillB1 = join(wsB.rayHome, 'state', 'skills', 'skill-alpha')
      const skillB2 = join(wsB.rayHome, 'state', 'skills', 'skill-beta')
      await mkdir(skillB1, { recursive: true })
      await mkdir(skillB2, { recursive: true })
      await writeFile(
        join(skillB1, 'SKILL.md'),
        ['---', 'name: skill-alpha', 'description: Skill Alpha v1', '---', '# Skill Alpha v1', ''].join('\n'),
        'utf8',
      )
      await writeFile(
        join(skillB2, 'SKILL.md'),
        ['---', 'name: skill-beta', 'description: Skill Beta v3', '---', '# Skill Beta v3', ''].join('\n'),
        'utf8',
      )
      hB.policy!.raySelf!.registerCapability('skill:skill-alpha', {
        kind: 'skill',
        version: '1.0.0',
        active: true,
        provenance: { origin: 'self' },
      })
      hB.policy!.raySelf!.registerCapability('skill:skill-beta', {
        kind: 'skill',
        version: '3.0.0',
        active: true,
        provenance: { origin: 'self' },
      })

      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config: Record<string, unknown>) => {
          inspect: (agent: unknown, runId?: string) => ReadonlyArray<{ name: string }>
        }
      }>('assistant-skills')
      const evalMod = await loadWorkspacePackage<{
        AssistantEvaluationService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-evaluation')
      const goalsMod = await loadWorkspacePackage<{
        AssistantGoalsService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-goals')
      await hB.ctx.plugin(evalMod.AssistantEvaluationService as never, {
        databasePath: join(wsB.rayHome, 'state', 'assistant-evaluation', 'eval.sqlite'),
      } as never)
      await hB.ctx.plugin(goalsMod.AssistantGoalsService as never, {
        databasePath: join(wsB.rayHome, 'state', 'assistant-goals', 'goals.sqlite'),
      } as never)
      await hB.ctx.plugin(skillsMod.AssistantSkillsService as never, {
        databasePath: join(wsB.rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
      } as never)

      const policyMod = await loadWorkspacePackage<{
        setApprovalReviewer: (session: Session, reviewer: 'user' | 'auto-review' | 'none') => boolean
      }>('assistant-policy')

      const ownerPrincipal = { channel: 'lark' as const, account: 'bot-1', tenant: 't', user: 'owner' }
      const chB = hB.delivery!.issuePairing('test', ownerPrincipal)
      hB.delivery!.confirmPairing({ challengeId: chB.challenge.id, principal: ownerPrincipal, code: chB.code })

      const initRead = await driverB.invoke(hB, ownerPrincipal, 'dm-teach-skills', 'ray_read_self', {})
      expect(initRead.isError, initRead.text).toBe(false)

      const db = new DatabaseSync(join(wsB.stateDir, 'delivery.sqlite'), { readOnly: true })
      let ownerSid = ''
      try {
        const row = db
          .prepare("SELECT session_id FROM conversation_bindings WHERE status = 'active' ORDER BY created_at DESC LIMIT 1")
          .get() as { session_id: string } | undefined
        ownerSid = row?.session_id ?? ''
      } finally {
        db.close()
      }
      expect(ownerSid).not.toBe('')
      const sid = SessionId(ownerSid)
      const existingInit = hB.ctx.agents.get(sid)
      const resumedInit = existingInit === undefined ? await hB.ctx.agents.resume({ resumeSessionId: sid }) : undefined
      try {
        const initAgent = existingInit ?? resumedInit!.agent
        const s = initAgent.session as unknown as { append: (t: string, d: unknown) => void }
        s.append('approval/policy', { policy: 'never' })
        s.append('sandbox/mode', { mode: 'danger-full-access' })
        policyMod.setApprovalReviewer(initAgent.session, 'none')
        await hB.ctx.sessionPersistence.flush()
      } finally {
        await resumedInit?.dispose()
      }

      const packDir = join(wsA.artifactsDir, 'teach-pack-skills')
      hA.policy!.raySelf!.exportTeachingPack(packDir)

      const res = await hB.policy!.raySelf!.importTeachingPack(packDir)
      expect(res.adoptedCapabilities).toContain('skill:skill-alpha')
      expect(res.keptExistingCapabilities).toContain('skill:skill-beta')
      expect(await readFile(join(skillB1, 'SKILL.md'), 'utf8')).toContain('Alpha v2')
      expect(JSON.parse(await readFile(join(skillB1, 'skill.json'), 'utf8'))).toMatchObject({ version: '2.0.0' })
      expect(await readFile(join(skillB2, 'SKILL.md'), 'utf8')).toContain('Beta v3')
      expect(hB.policy!.raySelf!.snapshot().manifest.capabilities['skill:skill-alpha']?.version).toBe('2.0.0')
      expect(hB.policy!.raySelf!.snapshot().manifest.capabilities['skill:skill-beta']?.version).toBe('3.0.0')

      const statusRes = await driverB.invoke(hB, ownerPrincipal, 'dm-teach-skills', 'skill_status', {})
      expect(statusRes.isError, statusRes.text).toBe(false)
      const statusItems = Array.isArray(statusRes.json) ? (statusRes.json as Array<{ name?: string }>) : []

      const existingAgent = hB.ctx.agents.get(sid)
      const resumed = existingAgent === undefined ? await hB.ctx.agents.resume({ resumeSessionId: sid }) : undefined
      const ownerAgent = existingAgent ?? resumed!.agent
      expect(hB.ctx.get('skills' as never)).toBeDefined()
      const skillRegistry = hB.ctx.get('skills' as never) as unknown as {
        list: (opts: { scope?: unknown; cwd?: string }) => Promise<ReadonlyArray<{ name: string }>>
      }
      let catalog: ReadonlyArray<{ name: string }> = []
      try {
        catalog = await skillRegistry.list({ scope: ownerAgent, cwd: wsB.workspace })
      } finally {
        await resumed?.dispose()
      }

      expect(
        statusItems.some(s => s.name === 'skill-alpha') || catalog.some(s => s.name === 'skill-alpha'),
      ).toBe(true)
    })

    it('T1-F7-03: importTeachingPack imports memories, episodes, and reflections with taught provenance and makes them immediately recallable', async () => {
      const wsA = await tracker.create('t1-f7-03-a-')
      const wsB = await tracker.create('t1-f7-03-b-')
      const hA = await createRayCordisHarness({ workspace: wsA, personalMemory: true })
      const hB = await createRayCordisHarness({ workspace: wsB, personalMemory: true })
      harnesses.push(hA, hB)

      const sessA = hA.ctx.sessions.create(SessionId('teach-ep-a'), { meta: { cwd: wsA.workspace, agentPreset: 'standard' } })
      hA.policy!.raySelf!.setSessionRole('teach-ep-a', 'front-consciousness')
      appendE2eTurn(sessA, 1, '老师传授关键词-Lotus77', '已掌握 Lotus77 经验')
      await hA.ctx.sessionPersistence.flush()

      await mkdir(join(wsA.rayHome, 'reflections'), { recursive: true })
      await writeFile(
        join(wsA.rayHome, 'reflections', 'weekly-review.jsonl'),
        `${JSON.stringify({ id: 'refl-1', level: 'weekly-review', summary: '周复盘总结' })}\n`,
        'utf8',
      )
      await writeFile(join(wsA.rayHome, 'state', 'feishu.token'), 'secret-token-value', 'utf8')

      const packDir = join(wsA.artifactsDir, 'teach-pack-mem')
      hA.policy!.raySelf!.exportTeachingPack(packDir)
      expect(existsSync(join(packDir, 'feishu.token'))).toBe(false)
      expect(existsSync(join(packDir, 'kernel.json'))).toBe(false)

      const res = await hB.policy!.raySelf!.importTeachingPack(packDir)
      expect(res.importedEpisodes).toBeGreaterThanOrEqual(1)
      expect(res.importedReflections).toBeGreaterThanOrEqual(1)

      const teacherRayId = hA.policy!.raySelf!.snapshot().selfModel.rayId
      const recalled = hB.personalMemory!.episodicRuntime()!.recall({ query: 'Lotus77' })
      expect(recalled.turns.some(t => t.text.includes('Lotus77') && t.channel.startsWith(`taught:${teacherRayId}`))).toBe(true)

      const taughtRefl = await readFile(join(wsB.rayHome, 'reflections', 'taught.jsonl'), 'utf8')
      expect(taughtRefl).toContain('周复盘总结')
    })

    it('T1-F7-04: ray_teach_export, ray_teach_import, and ray_home_import auto-detection work end-to-end in owner session', async () => {
      const wsA = await tracker.create('t1-f7-04-a-')
      const wsB = await tracker.create('t1-f7-04-b-')
      const driverA = createDeliveryToolDriver()
      const driverB = createDeliveryToolDriver()
      const hA = await createRayCordisHarness({
        workspace: wsA,
        llmStream: driverA.llmStream,
        delivery: { ownerRoutes: [] },
        personalMemory: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: [
            {
              id: 'allow-pair-issue',
              effect: 'allow',
              subject: { kind: 'external', id: 'local:test' },
              actions: ['pair.issue'],
              resource: { kind: 'message', id: 'pairing' },
              context: { initiators: ['foreground'] },
            },
            {
              id: 'allow-pair-confirm',
              effect: 'allow',
              subject: { kind: 'external', id: 'lark/bot-1/t/owner' },
              actions: ['pair.confirm', 'ingest'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
            {
              id: 'allow-reply-owner',
              effect: 'allow',
              subject: { kind: 'agent', id: 'standard', workspace: wsA.workspace, principal: 'lark/bot-1/t/owner' },
              actions: ['reply'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external', 'foreground'] },
            },
          ],
        },
      })
      const hB = await createRayCordisHarness({
        workspace: wsB,
        llmStream: driverB.llmStream,
        delivery: { ownerRoutes: [] },
        personalMemory: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: [
            {
              id: 'allow-pair-issue',
              effect: 'allow',
              subject: { kind: 'external', id: 'local:test' },
              actions: ['pair.issue'],
              resource: { kind: 'message', id: 'pairing' },
              context: { initiators: ['foreground'] },
            },
            {
              id: 'allow-pair-confirm',
              effect: 'allow',
              subject: { kind: 'external', id: 'lark/bot-1/t/owner' },
              actions: ['pair.confirm', 'ingest'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
            {
              id: 'allow-reply-owner',
              effect: 'allow',
              subject: { kind: 'agent', id: 'standard', workspace: wsB.workspace, principal: 'lark/bot-1/t/owner' },
              actions: ['reply'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external', 'foreground'] },
            },
          ],
        },
      })
      harnesses.push(hA, hB)

      hB.policy!.raySelf!.evolveSelfModel({ name: '青鸾', reason: 'recipient' })

      const ownerPrincipal = { channel: 'lark' as const, account: 'bot-1', tenant: 't', user: 'owner' }
      const chA = hA.delivery!.issuePairing('test', ownerPrincipal)
      hA.delivery!.confirmPairing({ challengeId: chA.challenge.id, principal: ownerPrincipal, code: chA.code })
      const chB = hB.delivery!.issuePairing('test', ownerPrincipal)
      hB.delivery!.confirmPairing({ challengeId: chB.challenge.id, principal: ownerPrincipal, code: chB.code })

      const packDir = join(wsA.artifactsDir, 'tool-teach-pack')
      const expRes = await driverA.invoke(hA, ownerPrincipal, 'dm-1', 'ray_teach_export', { destination: packDir })
      expect(expRes.isError, expRes.text).toBe(false)
      const expVal = expRes.json as { ok: boolean; packId: string; credentialsExcluded: boolean }
      expect(expVal.ok).toBe(true)
      expect(expVal.credentialsExcluded).toBe(true)
      expect(expVal.packId).toMatch(/^teach-/)
      const packManifest = JSON.parse(await readFile(join(packDir, 'teaching-pack.json'), 'utf8')) as {
        protocol: string
      }
      expect(packManifest.protocol).toBe('ray-teaching-pack/v1')

      const impRes = await driverB.invoke(hB, ownerPrincipal, 'dm-1', 'ray_home_import', { source_dir: packDir })
      expect(impRes.isError, impRes.text).toBe(false)
      const impVal = impRes.json as { mode: string; identityPreserved: boolean; recipientName: string }
      expect(impVal.mode).toBe('teaching-pack')
      expect(impVal.identityPreserved).toBe(true)
      expect(impVal.recipientName).toBe('青鸾')
    })

    it('T1-F7-05: taught capability supports 1-turn /veto rollback to recipient backup and idempotent re-import produces zero duplicates', async () => {
      const wsA = await tracker.create('t1-f7-05-a-')
      const wsB = await tracker.create('t1-f7-05-b-')
      const hA = await createRayCordisHarness({ workspace: wsA, hotplug: true })
      const hB = await createRayCordisHarness({ workspace: wsB, hotplug: true })
      harnesses.push(hA, hB)

      await hA.hotplug!.stageAndTrialPlugin({
        slug: 'taught-veto',
        version: '2.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayTaughtVeto", { ver: "2.0.0" }) }\n' }],
      })
      await hA.hotplug!.promotePluginLive({ slug: 'taught-veto', version: '2.0.0' })

      await hB.hotplug!.stageAndTrialPlugin({
        slug: 'taught-veto',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayTaughtVeto", { ver: "1.0.0" }) }\n' }],
      })
      await hB.hotplug!.promotePluginLive({ slug: 'taught-veto', version: '1.0.0' })

      const packDir = join(wsA.artifactsDir, 'teach-veto-pack')
      hA.policy!.raySelf!.exportTeachingPack(packDir)

      const first = await hB.policy!.raySelf!.importTeachingPack(packDir)
      expect(first.alreadyImported).toBe(false)
      expect(first.adoptedCapabilities).toContain('plugin:taught-veto')

      const second = await hB.policy!.raySelf!.importTeachingPack(packDir)
      expect(second.alreadyImported).toBe(true)
      expect(second.importedMemories).toBe(0)
      expect(second.importedEpisodes).toBe(0)

      const veto = await hB.policy!.raySelf!.vetoByOwner({
        targetCapabilityId: 'plugin:taught-veto',
        reason: 'revert taught plugin',
        ownerProof: 'owner:t1-f7-05',
      })
      expect(veto.ok).toBe(true)
      expect(hB.policy!.raySelf!.snapshot().manifest.capabilities['plugin:taught-veto']?.version).toBe('1.0.0')
    }, 20_000)
  })
})
