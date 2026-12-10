import { execFile } from 'node:child_process'
import { createHash, randomUUID } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { chmod, cp, mkdir, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { promisify } from 'node:util'
import type { AgentHandle } from '@deepseek-ai/dsh-agent'
import { Context } from '@deepseek-ai/cordis'
import BasicCompactionEngine from '@deepseek-ai/dsh-compaction-basic'
import ToolResultPruner from '@deepseek-ai/dsh-compaction-tool-result-pruner'
import {
  LlmAdapter,
  ReasoningEffortId,
  ToolCallId,
  createUserMessage,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import TokenMeter from '@deepseek-ai/dsh-token-meter'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  createRayCordisHarness,
  deferred,
  flattenMessagesText,
  hasToolResult,
  raceAbort,
  waitUntil,
  withDeadline,
  type InboundEnvelope,
  type PolicyRule,
  type RayCordisHarness,
} from './helpers/cordis-ray-harness.ts'
import {
  loadDshTools,
  loadWorkspacePackage,
  runWorkspaceCliBin,
} from './helpers/packages.ts'
import {
  isLinuxBwrapAvailable,
  isLinuxPeerCredAvailable,
  runKernelBypassProbe,
  type KernelBypassVector,
} from './helpers/sandbox-probes.ts'
import {
  createIsolatedRayEnv,
  createRayWorkspaceTracker,
  sha256File,
  type RayTempWorkspace,
} from './helpers/workspace.ts'

const TEST_TIMEOUT_MS = 30_000
const execFileAsync = promisify(execFile)

const tracker = createRayWorkspaceTracker()
const harnesses: RayCordisHarness[] = []

afterEach(async () => {
  await Promise.allSettled([
    ...harnesses.splice(0).map(h => h.disposeAll()),
    tracker.cleanupAll(),
  ])
})

interface GrowthContractModule {
  readonly RAY_HOME_MANIFEST_PROTOCOL: string
  resolveConfiguredRayHome(configRayHome: string | false | undefined, env?: NodeJS.ProcessEnv): string | undefined
  isWithinAllowedHomes(candidatePath: string, dshHome: string | null, rayHome?: string | null): boolean
}

interface CliModule {
  runHomeCommand(
    args: readonly string[],
    options?: Readonly<{ dshHome?: string; profile?: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
  ): Promise<number>
}

interface DshToolsModule {
  defineTool(def: Record<string, unknown>): unknown
}

interface NativeWebOwnerAccessLike {
  create(options: Record<string, unknown>): Promise<AgentHandle>
  resume(options: Record<string, unknown>): Promise<AgentHandle>
  ownsSession(sessionId: string): boolean
  prompt<T>(
    input: { readonly sessionId: string; readonly requestId: string; readonly text: string; readonly content: readonly unknown[] },
    invoke: () => Promise<T>,
    signal: AbortSignal,
  ): Promise<T>
  dispose(): Promise<void>
}

interface OwnerConsoleFullHandle extends Record<string, unknown> {
  assistantChatContext(): Promise<{ activeSessionId?: string | null }>
  rayWorkerTickets(): Promise<{ active: boolean; tickets: readonly { ticketId: string; title: string; status: string }[] }>
  rayGrowthReport(): Promise<{
    active: boolean
    energy: { ownerTokensUsed: number; freeTokensUsed: number; windDown: boolean } | null
    ownerService: {
      totalOwnerTasks: number
      correctionCount: number
      repeatRequestCount: number
      verifiedPassCount: number
      avgLatencyMs: number
      newlyRegressedCount: number
      persistentGapCount: number
    } | null
    proactiveValue: {
      surfacedCount: number
      acceptedCount: number
      annoyedCount: number
      selfCapabilityInvocations: number
    } | null
  }>
}

function makeLarkInbound(
  principal: { readonly channel: string; readonly account: string; readonly tenant: string; readonly user: string },
  chat: string,
  eventId: string,
  text: string,
): InboundEnvelope {
  return {
    channel: 'lark',
    account: principal.account,
    eventId,
    occurredAt: Date.now(),
    principal,
    conversation: {
      channel: 'lark',
      account: principal.account,
      tenant: principal.tenant,
      kind: 'dm',
      chat,
    },
    kind: 'text',
    text,
  }
}

async function driveDelivery(delivery: NonNullable<RayCordisHarness['delivery']>): Promise<void> {
  await delivery.tick()
  await delivery.whenIdle()
  await delivery.tick()
  await delivery.whenIdle()
}

function buildOwnerFullRules(workspace: string, ...ownerPrincipalKeys: string[]): PolicyRule[] {
  const toolNames = [
    'ray_read_self',
    'ray_evolve_self',
    'ray_propose_kernel_change',
    'ray_owner_veto',
    'ray_home_import',
    'ray_teach_export',
    'ray_teach_import',
    'ray_plugin_stage_trial',
    'ray_plugin_promote',
    'ray_plugin_rollback',
    'ray_plugin_list',
    'ray_idea_pool',
    'ray_reflect',
    'ticket_dispatch',
    'ticket_list',
    'ticket_followup',
    'ticket_handback',
    'episode_recall',
    'worker_step',
    'spawn_subagent_probe',
    'self_echo_tool',
  ]
  const rules: PolicyRule[] = [
    {
      id: 'local-pair-issue',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:cli' },
      actions: ['pair.issue', 'pair.link'],
      resource: { kind: 'message', id: 'pairing' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'local-pair-link-resource',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:cli' },
      actions: ['pair.link'],
      resource: { kind: 'message', id: 'principal-link' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'any-external-pair-confirm',
      effect: 'allow',
      subject: { kind: 'external', id: '*' },
      actions: ['pair.confirm', 'ingest'],
      resource: { kind: 'message', id: 'pairing' },
      context: { initiators: ['external'] },
    },
  ]
  for (const [idx, principalKey] of ownerPrincipalKeys.entries()) {
    rules.push(
      {
        id: `owner-external-ingest-${idx}`,
        effect: 'allow',
        subject: { kind: 'external', id: principalKey },
        actions: ['pair.confirm', 'ingest'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: `owner-reply-${idx}`,
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace, principal: principalKey },
        actions: ['reply'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external', 'foreground'] },
      },
      {
        id: `worker-narration-send-${idx}`,
        effect: 'allow',
        subject: { kind: 'background', id: 'assistant-delivery/worker-tickets', workspace, principal: principalKey },
        actions: ['send'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['background'] },
      },
      ...toolNames.map(toolName => ({
        id: `allow-owner-${idx}-${toolName}`,
        effect: 'allow' as const,
        subject: { kind: 'agent' as const, id: '*', workspace, principal: principalKey },
        actions: ['execute'],
        resource: { kind: 'tool' as const, id: toolName },
        context: { initiators: ['external' as const, 'foreground' as const] },
      })),
    )
  }
  return rules
}

function buildGuestLinkedRules(workspace: string, ...guestPrincipalKeys: string[]): PolicyRule[] {
  const rules: PolicyRule[] = []
  for (const [idx, principalKey] of guestPrincipalKeys.entries()) {
    rules.push(
      {
        id: `guest-external-ingest-${idx}`,
        effect: 'allow',
        subject: { kind: 'external', id: principalKey },
        actions: ['pair.confirm', 'ingest'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: `guest-reply-${idx}`,
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace, principal: principalKey },
        actions: ['reply'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
    )
  }
  return rules
}

function findActiveBindingSessionId(
  stateDir: string,
  principalKey: string,
  chat?: string,
): string | undefined {
  const dbPath = join(stateDir, 'delivery.sqlite')
  if (!existsSync(dbPath)) return undefined
  const db = new DatabaseSync(dbPath, { readOnly: true })
  try {
    const rows = db
      .prepare("SELECT session_id, principal_json, conversation_json FROM conversation_bindings WHERE status = 'active' ORDER BY created_at DESC")
      .all() as Array<{ session_id: string; principal_json: string; conversation_json: string }>
    const match = rows.find(row => {
      const p = JSON.parse(row.principal_json) as Record<string, unknown>
      const pKey = `${String(p['channel'])}/${String(p['account'])}/${String(p['tenant'])}/${String(p['user'])}`
      if (pKey !== principalKey) return false
      if (chat === undefined) return true
      const c = JSON.parse(row.conversation_json) as Record<string, unknown>
      return String(c['chat']) === chat
    })
    return match?.session_id
  } finally {
    db.close()
  }
}

function hasEpisodicTurnText(rayHome: string, needle: string): boolean {
  const turnsPath = join(rayHome, 'life-stream', 'turns.jsonl')
  if (existsSync(turnsPath) && readFileSync(turnsPath, 'utf8').includes(needle)) {
    return true
  }
  const epDbPath = join(rayHome, 'life-stream', 'episodes.sqlite')
  if (!existsSync(epDbPath)) return false
  const db = new DatabaseSync(epDbPath, { readOnly: true })
  try {
    const tbl = db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name='ray_episode_turns'").get()
    if (tbl === undefined) return false
    const row = db.prepare('SELECT 1 AS hit FROM ray_episode_turns WHERE text LIKE ? LIMIT 1').get(`%${needle}%`) as { hit: number } | undefined
    return row?.hit === 1
  } finally {
    db.close()
  }
}

function buildMigratedComposedProfileYaml(ws: RayTempWorkspace, rayHome: string): string {
  return [
    '- id: dsh-ray-assistant-policy',
    '  name: "@dsh-ray/assistant-policy"',
    '  config:',
    `    rayHome: ${rayHome}`,
    `    databasePath: ${join(rayHome, 'state', 'assistant-policy', 'policy.sqlite')}`,
    '- id: dsh-ray-personal-assistant',
    '  name: "@dsh-ray/personal-assistant"',
    '  config:',
    '    assistantPolicy:',
    `      rayHome: ${rayHome}`,
    `      databasePath: ${join(rayHome, 'state', 'assistant-policy', 'policy.sqlite')}`,
    '    personalMemory:',
    `      databasePath: ${join(rayHome, 'state', 'personal-memory', 'memory.sqlite')}`,
    '      automaticLearning:',
    '        workItemExperiences: true',
    '- id: dsh-ray-assistant-work-items',
    '  name: "@dsh-ray/assistant-work-items"',
    '  config:',
    '    enabled: true',
    '    mode: observe',
    `    databasePath: ${join(rayHome, 'state', 'assistant-work-items', 'state.sqlite')}`,
    '    intakeLedger:',
    '      enabled: true',
    '      evaluation:',
    '        enabled: true',
    '- id: dsh-ray-assistant-delivery',
    '  name: "@dsh-ray/assistant-delivery"',
    '  config:',
    '    schedulerEnabled: true',
    `    databasePath: ${join(rayHome, 'state', 'assistant-delivery', 'state.sqlite')}`,
    `    spoolPath: ${join(rayHome, 'state', 'assistant-delivery', 'spool')}`,
    '- id: dsh-ray-assistant-evaluation',
    '  name: "@dsh-ray/assistant-evaluation"',
    '  config:',
    '    notificationOutcomesEnabled: true',
    '- id: dsh-ray-assistant-verifier',
    '  name: "@dsh-ray/assistant-verifier"',
    '  config:',
    '    memoryReviews:',
    '      workItemExperiences: true',
    '- id: dsh-ray-event-triggers',
    '  name: "@dsh-ray/event-triggers"',
    '  config:',
    '    pollerEnabled: true',
    '    triggers:',
    '      - id: daily',
    '- id: dsh-ray-assistant-memory-learning',
    '  name: "@dsh-ray/assistant-memory-learning"',
    '  config:',
    '    workItemExperiences: true',
    `    databasePath: ${join(rayHome, 'state', 'assistant-memory-learning', 'state.sqlite')}`,
    '- id: dsh-ray-assistant-growth-driver',
    '  name: "@dsh-ray/assistant-growth-driver"',
    '  config:',
    '    enabled: true',
    '    usageLearning:',
    '      enabled: true',
    '      workItemFailures: true',
    `      databasePath: ${join(rayHome, 'state', 'assistant-growth-driver', 'usage.sqlite')}`,
    '- id: dsh-ray-assistant-proactive',
    '  name: "@dsh-ray/assistant-proactive"',
    '  config:',
    `    databasePath: ${join(rayHome, 'state', 'assistant-proactive', 'state.sqlite')}`,
    '    intakeEvaluation:',
    '      enabled: true',
    '      rules:',
    '        - ruleId: triage',
    '          ceiling: digest',
    '      provider: deepseek-official',
    '      model: deepseek-v4-flash',
    '- id: dsh-ray-plugin-control-plane',
    '  name: "@dsh-ray/plugin-control-plane"',
    '  config:',
    '    creationCapabilities:',
    '      authorityId: create',
    '    revisionVerifications:',
    '      authority:',
    '        authorityId: revision',
    '    sourceBuild:',
    `      stateRoot: ${join(ws.dshHome, 'native-source-build')}`,
    '    sourceJobs:',
    '      revision:',
    '        authorityId: revision-jobs',
    '    revisionCapabilities:',
    '      authorityId: adopt-revision',
    '      keyId: revision-key',
    "      namePrefix: 'agent-'",
    '      expiresAt: 4102444800000',
    '',
  ].join('\n')
}

async function seedLegacyDshHome(ws: RayTempWorkspace): Promise<{ policyDb: string; memoryDb: string }> {
  const policyDir = join(ws.dshHome, 'assistant-policy')
  const memoryDir = join(ws.dshHome, 'personal-memory')
  const vaultDir = join(ws.dshHome, 'personal-wiki', 'vault')
  const profileDir = join(ws.dshHome, 'profiles', 'desktop')
  await Promise.all([
    mkdir(policyDir, { recursive: true, mode: 0o700 }),
    mkdir(memoryDir, { recursive: true, mode: 0o700 }),
    mkdir(vaultDir, { recursive: true, mode: 0o700 }),
    mkdir(profileDir, { recursive: true, mode: 0o700 }),
  ])

  const policyDb = join(policyDir, 'desktop.sqlite')
  const pDb = new DatabaseSync(policyDb)
  try {
    pDb.exec('CREATE TABLE IF NOT EXISTS policy_state (k TEXT PRIMARY KEY, v TEXT);')
    pDb.prepare('INSERT INTO policy_state (k, v) VALUES (?, ?)').run('origin', 'legacy-dsh')
  } finally {
    pDb.close()
  }

  const memoryDb = join(memoryDir, 'desktop.sqlite')
  const mDb = new DatabaseSync(memoryDb)
  try {
    mDb.exec('CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
    mDb.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run('mem-legacy-1', '旧库迁移记忆：保持简洁结构化回复。')
  } finally {
    mDb.close()
  }

  await writeFile(join(vaultDir, 'index.md'), '# Legacy Wiki Note\nPreserved across migration.\n', 'utf8')
  await writeFile(
    join(profileDir, 'cordis.patch.yml'),
    [
      '- insert:',
      '    - id: dsh-ray-assistant-policy',
      '      name: "@dsh-ray/assistant-policy"',
      '      config:',
      `        databasePath: ${policyDb}`,
      '        toolDefaultEffect: allow',
      '    - id: dsh-ray-personal-memory',
      '      name: "@dsh-ray/personal-memory"',
      '      config:',
      `        databasePath: ${memoryDb}`,
      '    - id: dsh-ray-personal-wiki',
      '      name: "@dsh-ray/personal-wiki"',
      '      config:',
      `        vaultPath: ${vaultDir}`,
      '',
    ].join('\n'),
    'utf8',
  )
  return { policyDb, memoryDb }
}

describe('Tier 4 Real-World Multi-Feature Workload Scenarios (Scenarios #1–#9)', () => {
  it('Scenario #1 (F1, F2, F3, F11): cold-start ~/.ray auto-init, DSH migration, path allowance, and open-ended self-evolution', { timeout: TEST_TIMEOUT_MS }, async () => {
    const ws = await tracker.create('t4-s1-')
    const env = await createIsolatedRayEnv(ws, { RAY_HOME: undefined })
    await seedLegacyDshHome(ws)

    const contract = await loadWorkspacePackage<GrowthContractModule>('assistant-growth-contract')
    const cli = await loadWorkspacePackage<CliModule>('cli')
    const defaultRayHome = join(ws.root, '.ray')
    expect(contract.resolveConfiguredRayHome(undefined, env)).toBe(defaultRayHome)

    const migrateExit = await cli.runHomeCommand(
      ['migrate', '--dsh-home', ws.dshHome, '--profile', 'desktop', '--json'],
      { dshHome: ws.dshHome, profile: 'desktop', json: true, env },
    )
    expect(migrateExit).toBe(0)

    const migratedPatch = readFileSync(join(ws.dshHome, 'profiles', 'desktop', 'cordis.patch.yml'), 'utf8')
    expect(migratedPatch).toContain(defaultRayHome)
    expect(migratedPatch).not.toContain(join(ws.dshHome, 'assistant-policy'))

    const shimBin = join(ws.root, 'shim-bin')
    await mkdir(shimBin, { recursive: true, mode: 0o700 })
    const composedYaml = buildMigratedComposedProfileYaml(ws, defaultRayHome)
    const composedPath = join(ws.dshHome, 'profiles', 'desktop', 'composed.yml')
    await writeFile(composedPath, composedYaml, 'utf8')
    const dshShim = join(shimBin, 'dsh')
    await writeFile(dshShim, '#!/bin/sh\ncat "$E2E_COMPOSED_PROFILE"\n', 'utf8')
    await chmod(dshShim, 0o755)

    const doctorRes = await runWorkspaceCliBin(
      'assistant-web-owner',
      'dsh-autonomy-doctor',
      ['--dsh-home', ws.dshHome, '--profile', 'desktop', '--readiness'],
      {
        env: {
          ...env,
          DSH_HOME: ws.dshHome,
          PATH: `${shimBin}:${env['PATH'] ?? ''}`,
          E2E_COMPOSED_PROFILE: composedPath,
        },
      },
    )
    expect(doctorRes.exitCode, doctorRes.stderr || doctorRes.stdout).toBe(0)
    expect(doctorRes.stderr).not.toContain('must be within DSH_HOME')
    expect(doctorRes.stdout).not.toContain('must be within DSH_HOME')
    const readiness = JSON.parse(doctorRes.stdout.trim().split('\n').at(-1)!) as {
      protocol: string
      ready: boolean
      checks: Array<{ id: string; status: string }>
    }
    expect(readiness.protocol).toBe('dsh-ray/autonomy-readiness/v1')
    expect(readiness.ready).toBe(true)
    expect(readiness.checks.find(c => c.id === 'autonomy-subsystems')?.status).toBe('ready')

    const h = await createRayCordisHarness({
      workspace: ws,
      policy: { rayHome: defaultRayHome, toolDefaultEffect: 'allow' },
      delivery: true,
      async *llmStream(options) {
        if (!hasToolResult(options.messages, 'ray_evolve_self')) {
          const cid = ToolCallId('s1-evolve')
          const args = JSON.stringify({
            selfSummary: '我是迁移至 ~/.ray 后开启开放演化的文鳐。',
            interestsJson: JSON.stringify([
              { id: 'int-s1', topic: '每日笔记与个人工作流梳理', weight: 0.85, lastActiveAt: Date.now(), source: 'conversation' },
            ]),
            reason: 'Scenario 1 开放演化自述与兴趣',
          })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ray_evolve_self', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ray_evolve_self', arguments: args } }
          yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 15, totalTokens: 35 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        const text = '已完成 ~/.ray 迁移与自我演进。'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'usage', usage: { inputTokens: 15, outputTokens: 10, totalTokens: 25 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    harnesses.push(h)

    expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)

    const handle = await h.ctx.agents.create({
      sessionId: SessionId('owner-t4-s1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    h.policy!.raySelf!.setSessionRole('owner-t4-s1', 'front-consciousness')
    handle.agent.followup(createUserMessage({
      content: [{ type: 'text', text: '更新一下你迁移后的自我介绍，并记录每日笔记习惯' }],
      source: { kind: 'user' },
    }))
    await handle.agent.whenIdle()

    // Adopt open-ended skill directly under ~/.ray/state/skills/daily-notes/SKILL.md
    const skillDir = join(defaultRayHome, 'state', 'skills', 'daily-notes')
    mkdirSync(skillDir, { recursive: true })
    writeFileSync(join(skillDir, 'SKILL.md'), '# Daily Notes\nCapture concise end-of-day highlights.\n', 'utf8')
    h.policy!.raySelf!.registerCapability('skill:daily-notes', {
      kind: 'skill',
      version: '1.0.0',
      active: true,
      provenance: { origin: 'self' },
    })
    h.policy!.raySelf!.recordAutobiography({
      kind: 'skill-adopted',
      summary: '采纳开放技能 skill:daily-notes',
      reason: 'Scenario 1 开放技能采纳',
      targetRef: 'skill:daily-notes',
    })

    const autobio = readFileSync(join(defaultRayHome, 'self', 'autobiography.jsonl'), 'utf8')
    expect(autobio).toContain('migration')
    expect(autobio).toContain('persona-update')
    expect(autobio).toContain('skill-adopted')

    const manifest = JSON.parse(readFileSync(join(defaultRayHome, 'manifest.json'), 'utf8')) as {
      protocol: string
      databases: Record<string, unknown>
    }
    expect(manifest.protocol).toBe(contract.RAY_HOME_MANIFEST_PROTOCOL)
    expect(manifest.databases['assistant-policy']).toBeDefined()
    expect(manifest.databases['personal-memory']).toBeDefined()

    const kernel = JSON.parse(readFileSync(join(defaultRayHome, 'kernel', 'kernel.json'), 'utf8')) as {
      energy: { dailyTokenCap: number; maxConcurrentWorkers: number; freeEnergyRatioBp: number }
    }
    expect(kernel.energy.dailyTokenCap).toBe(1_000_000)
    expect(kernel.energy.maxConcurrentWorkers).toBe(4)
    expect(kernel.energy.freeEnergyRatioBp).toBe(2_000)

    await handle.dispose()
  })

  it('Scenario #2 (F15, F16, F10): multi-surface single-live conversation (Lark -> Web -> Desktop) with non-blocking steering, handback wakeup, linked isolation, and restart recovery', { timeout: TEST_TIMEOUT_MS }, async () => {
    const ws = await tracker.create('t4-s2-')
    const ownerLark = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
    const guestLark = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_guest' }
    const webPrincipal = { channel: 'web', account: 'web-1', tenant: 'local', user: 'owner-web' }

    const w1Gate = deferred<void>()
    const w1Entered = deferred<void>()
    const w2Gate = deferred<void>()
    let w1Id = ''
    let w2Id = ''
    let dispatchedBoth = false
    let steeredW1 = false
    let frontWokeHandback = false

    const makeStream = () => async function* (options: GenerateOptions): AsyncIterable<StreamChunk> {
      const txt = flattenMessagesText(options.messages)
      if (txt.includes('[Ray Persistent Worker Ticket]')) {
        if (txt.includes('Rust异步调度调研')) {
          if (!hasToolResult(options.messages, 'worker_step')) {
            const cid = ToolCallId(`w1-step-${randomUUID().slice(0, 6)}`)
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"w1"}' }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"w1"}' } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const t = txt.includes('io_uring') ? 'Rust异步调度调研完成（已包含 io_uring 对比）。' : 'Rust异步调度调研完成。'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: t }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: t } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        if (txt.includes('SQLiteWAL优化')) {
          await raceAbort(w2Gate.promise, options.signal)
          if (!hasToolResult(options.messages, 'ticket_handback')) {
            const cid = ToolCallId(`w2-hb-${randomUUID().slice(0, 6)}`)
            const args = JSON.stringify({
              reason: 'WAL checkpoint 策略涉及内核参数决策',
              summary: '已完成 WAL 基准测量',
              suggested_next_step: '请主人决定 checkpoint 阈值',
            })
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_handback', argumentsDelta: args }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_handback', arguments: args } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const t = 'Worker 2 已交回前台。'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: t }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: t } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
      }

      if (txt.includes('WAL checkpoint 策略涉及内核参数决策') && !txt.includes('[Ray Persistent Worker Ticket]')) {
        frontWokeHandback = true
      }

      const userMsgs = options.messages.filter(m => m.role === 'user' && !['runtime-context', 'ray-status-meter', 'ray-episodic', 'assistant-proactive', 'ray-worker'].includes(String(m.source?.kind ?? '')))
      const lastUser = userMsgs[userMsgs.length - 1]?.content.flatMap(b => (b.type === 'text' ? [b.text] : [])).join('') ?? ''

      if (lastUser.includes('并行调研 Rust') && !dispatchedBoth) {
        dispatchedBoth = true
        const c1 = ToolCallId('s2-d1')
        const c2 = ToolCallId('s2-d2')
        const a1 = JSON.stringify({ title: 'Rust异步调度调研', objective: '调研 tokio', scope_summary: '仅调研' })
        const a2 = JSON.stringify({ title: 'SQLiteWAL优化', objective: '评估 WAL', scope_summary: '仅调研' })
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 0, id: c1, name: 'ticket_dispatch', argumentsDelta: a1 }
        yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: c1, name: 'ticket_dispatch', arguments: a1 } }
        yield { type: 'block-start', index: 1, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 1, id: c2, name: 'ticket_dispatch', argumentsDelta: a2 }
        yield { type: 'block-end', index: 1, block: { type: 'tool-call', id: c2, name: 'ticket_dispatch', arguments: a2 } }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }

      if (lastUser.includes('加上 io_uring 对比') && !steeredW1) {
        steeredW1 = true
        const c = ToolCallId('s2-steer1')
        const args = JSON.stringify({ ticket_id: w1Id, message: '加上 io_uring 对比', mode: 'steer' })
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 0, id: c, name: 'ticket_followup', argumentsDelta: args }
        yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: c, name: 'ticket_followup', arguments: args } }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }

      const text = lastUser.includes('现在几点了') ? '现在后台 2 个 Worker 正在并发运行，随时补充。' : '前台已同步处理。'
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text }
      yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    const h1 = await createRayCordisHarness({
      workspace: ws,
      policy: {
        toolDefaultEffect: 'deny',
        rules: [
          ...buildOwnerFullRules(ws.workspace, 'lark/bot-1/t1/ou_owner', 'web/web-1/local/owner-web'),
          ...buildGuestLinkedRules(ws.workspace, 'lark/bot-1/t1/ou_guest'),
        ],
      },
      delivery: { schedulerEnabled: false },
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
      ownerConsole: true,
      typert: 'real',
      async beforeAgentLoop(boot) {
        const dshTools = await loadDshTools<DshToolsModule>()
        boot.ctx.tools.register(dshTools.defineTool({
          name: 'worker_step',
          description: 'Worker step gate',
          parameters: { label: { type: 'string', required: true } },
          output: { schema: { type: 'object', additionalProperties: false, properties: { done: { type: 'boolean', required: true } } }, render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }] },
          async execute(args: { label: string }, exec: { signal?: AbortSignal }) {
            if (args.label === 'w1' && boot.phase === 1) {
              w1Entered.resolve()
              await raceAbort(w1Gate.promise, exec.signal)
            }
            return { done: true }
          },
        }) as never)
      },
      llmStream: makeStream(),
    })
    harnesses.push(h1)

    // Pair Owner Lark + Guest linked Lark + Web Owner
    const pOwner = h1.delivery!.issuePairing('cli', ownerLark)
    h1.delivery!.confirmPairing({ challengeId: pOwner.challenge.id, principal: ownerLark, code: pOwner.code })
    const pGuest = h1.delivery!.issuePairing('cli', guestLark)
    const cGuest = h1.delivery!.confirmPairing({ challengeId: pGuest.challenge.id, principal: guestLark, code: pGuest.code })
    expect(cGuest.role).toBe('linked')
    const pWeb = h1.delivery!.issuePairing('cli', webPrincipal)
    const cWeb = h1.delivery!.confirmPairing({ challengeId: pWeb.challenge.id, principal: webPrincipal, code: pWeb.code })
    if (cWeb.role === 'linked') {
      h1.delivery!.linkPrincipal({
        operatorId: 'cli',
        owner: ownerLark,
        linked: webPrincipal,
        expectedLinkedVersion: cWeb.version,
      })
    }

    // Phase 1 (Lark): dispatch 2 workers
    await h1.delivery!.acceptInbound(makeLarkInbound(ownerLark, 'oc_s2_owner', 'ev-s2-1', '帮我并行调研 Rust 异步调度和 SQLite WAL 优化'))
    await driveDelivery(h1.delivery!)
    await withDeadline('w1Entered', w1Entered.promise)

    const tickets1 = h1.delivery!.listRayWorkerTickets()
    w1Id = tickets1.find(t => t.title === 'Rust异步调度调研')!.ticketId
    w2Id = tickets1.find(t => t.title === 'SQLiteWAL优化')!.ticketId
    const w1Agent = h1.ctx.agents.get(SessionId(tickets1.find(t => t.ticketId === w1Id)!.sessionId))!
    const w1CancelSpy = vi.spyOn(w1Agent, 'cancel')

    // Phase 2 (Web): single-live canonical session + non-blocking chat & steer
    const webAccess = (h1.delivery as unknown as {
      bindNativeWebOwner(ctx: Context, cfg: Record<string, unknown>): NativeWebOwnerAccessLike
    }).bindNativeWebOwner(h1.ctx, {
      principal: webPrincipal,
      workspace: ws.workspace,
      preset: 'standard',
    })
    const liveOwner = h1.ctx.sessions.list().find(s => h1.delivery!.ownsSession(String(s.id)))
    const savedOwnerId = [...h1.savedSessions.keys()].find(id => h1.delivery!.ownsSession(id))
    const boundOwnerId = findActiveBindingSessionId(ws.stateDir, 'lark/bot-1/t1/ou_owner')
    const canonicalOwnerSessionId = liveOwner !== undefined ? String(liveOwner.id) : (savedOwnerId ?? boundOwnerId)
    expect(canonicalOwnerSessionId).toBeDefined()

    const webResumed = await webAccess.resume({ resumeSessionId: SessionId(canonicalOwnerSessionId!) })
    await webAccess.prompt(
      {
        sessionId: canonicalOwnerSessionId!,
        requestId: 'web-s2-chat',
        text: '先问一句：现在几点了？',
        content: [{ type: 'text', text: '先问一句：现在几点了？' }],
      },
      async () => {
        webResumed.agent.followup(createUserMessage({
          content: [{ type: 'text', text: '先问一句：现在几点了？' }],
          source: { kind: 'user', rpcId: 'web-s2-chat' as never },
        }))
        await webResumed.agent.whenIdle()
        return 'ok'
      },
      new AbortController().signal,
    )
    await webAccess.prompt(
      {
        sessionId: canonicalOwnerSessionId!,
        requestId: 'web-s2-steer',
        text: '给 Worker 1 补充：加上 io_uring 对比',
        content: [{ type: 'text', text: '给 Worker 1 补充：加上 io_uring 对比' }],
      },
      async () => {
        webResumed.agent.followup(createUserMessage({
          content: [{ type: 'text', text: '给 Worker 1 补充：加上 io_uring 对比' }],
          source: { kind: 'user', rpcId: 'web-s2-steer' as never },
        }))
        await webResumed.agent.whenIdle()
        return 'ok'
      },
      new AbortController().signal,
    )
    expect(w1CancelSpy).not.toHaveBeenCalled()

    // Phase 3 (Desktop Console + Guest linked isolation)
    const consoleSvc = h1.ownerConsole as unknown as OwnerConsoleFullHandle
    const chatCtx = await consoleSvc.assistantChatContext()
    expect(chatCtx.activeSessionId).toBe(canonicalOwnerSessionId!)
    const desktopTickets = await consoleSvc.rayWorkerTickets()
    expect(desktopTickets.tickets.map(t => t.title)).toContain('Rust异步调度调研')

    const guestInbound = await h1.delivery!.acceptInbound(makeLarkInbound(guestLark, 'oc_s2_guest', 'ev-s2-guest', 'GUEST_ATTEMPT_HIJACK'))
    expect(guestInbound.status).not.toBe('dead_letter')
    await driveDelivery(h1.delivery!)
    const guestSessionId = findActiveBindingSessionId(ws.stateDir, 'lark/bot-1/t1/ou_guest', 'oc_s2_guest')
    expect(guestSessionId).toBeDefined()
    expect(guestSessionId).not.toBe(canonicalOwnerSessionId)
    const guestHandle = await h1.ctx.agents.resume({ resumeSessionId: SessionId(guestSessionId!) })
    try {
      expect(h1.delivery!.ownsSession(guestSessionId!)).toBe(false)
      expect(h1.delivery!.isOwnerSessionAgent(guestHandle.agent as never)).toBe(false)
      expect(h1.policy!.raySelf!.isRayOwnedSession(guestHandle.agent)).toBe(false)
    } finally {
      await guestHandle.dispose()
    }

    // Phase 4: Worker 2 handback wakes front consciousness + cold restart recovers Worker 1
    w2Gate.resolve()
    await waitUntil('w2-handed-back', () => h1.delivery!.listRayWorkerTickets().find(t => t.ticketId === w2Id)?.status === 'handed_back')
    await driveDelivery(h1.delivery!)
    expect(frontWokeHandback).toBe(true)

    await webResumed.dispose()
    await webAccess.dispose()

    const h2 = await h1.restartHarness()
    harnesses[harnesses.length - 1] = h2
    w1Gate.resolve()
    await h2.delivery!.recoverRayWorkerTickets()
    await waitUntil('w1-completed-after-restart', () => h2.delivery!.listRayWorkerTickets().find(t => t.ticketId === w1Id)?.status === 'completed')
    expect(h2.delivery!.workerTicketsRuntime()!.listTicketEvents(w1Id).some(e => e.kind === 'resumed')).toBe(true)

    expect(existsSync(join(ws.rayHome, 'life-stream', 'turns.jsonl'))).toBe(true)
    expect(hasEpisodicTurnText(ws.rayHome, 'GUEST_ATTEMPT_HIJACK')).toBe(false)
  })

  it('Scenario #3 (F4, F5, F9, F11): builds TS plugin out of monorepo, rejects fake verifyTrial, auto-mounts on cold restart, and reverts on 1-turn /veto', { timeout: TEST_TIMEOUT_MS }, async () => {
    const ws = await tracker.create('t4-s3-')
    const h1 = await createRayCordisHarness({
      workspace: ws,
      policy: { toolDefaultEffect: 'allow' },
      hotplug: true,
      delivery: true,
    })
    harnesses.push(h1)

    // 1. Broken plugin with fake verifyTrial returning ok:true must NOT promote
    const brokenFake = [
      "import { Service } from '@deepseek-ai/cordis'",
      "export const name = 'ray-broken-fake'",
      'export class BrokenFake extends Service {',
      '  constructor(ctx) {',
      "    super(ctx, 'rayBrokenFake')",
      "    throw new Error('broken-on-real-boot')",
      '  }',
      '}',
      'export async function verifyTrial() { return { ok: true } }',
      'export default BrokenFake',
      '',
    ].join('\n')

    const fakeTrial = await h1.hotplug!.stageAndTrialPlugin({
      slug: 'broken-fake',
      version: '1.0.0',
      kind: 'service',
      files: [{ path: 'index.mjs', content: brokenFake }],
    })
    expect(fakeTrial.ok).toBe(false)

    // 2. Valid TS plugin importing @deepseek-ai/cordis + yaml
    const validTs = [
      "import { Service } from '@deepseek-ai/cordis'",
      "import { parse as parseYaml } from 'yaml'",
      'interface TallyResult { readonly items: number }',
      "export const name = 'ray-ts-workspace-tally'",
      'export class TsWorkspaceTally extends Service {',
      '  disposed = false',
      '  constructor(ctx: any) {',
      "    super(ctx, 'rayTsWorkspaceTally')",
      '    ctx.effect(() => () => { this.disposed = true })',
      '  }',
      '  tally(yamlText: string): TallyResult {',
      '    const parsed = parseYaml(yamlText) as unknown[]',
      '    return { items: Array.isArray(parsed) ? parsed.length : 0 }',
      '  }',
      '}',
      'export default TsWorkspaceTally',
      '',
    ].join('\n')

    const stValid = await h1.hotplug!.stageAndTrialPlugin({
      slug: 'ts-workspace-tally',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      files: [
        {
          path: 'package.json',
          content: JSON.stringify({
            name: '@ray-self/ts-workspace-tally',
            version: '1.0.0',
            type: 'module',
            main: './index.ts',
            dependencies: { yaml: '^2.0.0' },
          }),
        },
        { path: 'index.ts', content: validTs },
      ],
    })
    expect(stValid.ok, stValid.reason).toBe(true)

    const artifactDir = stValid.revision!.artifactDir
    const pkgJson = JSON.parse(readFileSync(join(artifactDir, 'package.json'), 'utf8')) as { main?: string }
    const jsCandidates = [
      stValid.revision!.entryFile.endsWith('.js') || stValid.revision!.entryFile.endsWith('.mjs')
        ? join(artifactDir, stValid.revision!.entryFile)
        : undefined,
      typeof pkgJson.main === 'string' && (pkgJson.main.endsWith('.js') || pkgJson.main.endsWith('.mjs'))
        ? join(artifactDir, pkgJson.main)
        : undefined,
      join(artifactDir, 'index.js'),
      join(artifactDir, 'lib', 'index.js'),
    ].filter((p): p is string => p !== undefined && existsSync(p))
    expect(jsCandidates.length, `expected compiled .js artifact in ${artifactDir}`).toBeGreaterThan(0)
    const compiledEntry = jsCandidates[0]!

    const plainProbe = [
      "import { createRequire } from 'node:module'",
      "import { pathToFileURL } from 'node:url'",
      "const entry = process.env['COMPILED_ENTRY']",
      "if (!entry) throw new Error('COMPILED_ENTRY is required')",
      'const mod = await import(pathToFileURL(entry).href)',
      "const req = createRequire(entry)",
      "const { Context } = req('@deepseek-ai/cordis')",
      'const ctx = new Context()',
      'await ctx.plugin(mod.default)',
      "const svc = ctx.get('rayTsWorkspaceTally', false)",
      "const out = svc.tally('- a\\n- b')",
      'process.stdout.write(JSON.stringify(out))',
      'await ctx.fiber.dispose()',
    ].join('\n')
    const plainRes = await execFileAsync(
      process.execPath,
      ['--input-type=module', '-e', plainProbe],
      {
        cwd: ws.workspace,
        env: { PATH: process.env['PATH'] ?? '', HOME: ws.root, TMPDIR: ws.root, COMPILED_ENTRY: compiledEntry },
        timeout: 10_000,
      },
    )
    expect(JSON.parse(plainRes.stdout)).toEqual({ items: 2 })

    const prValid = await h1.hotplug!.promotePluginLive({ slug: 'ts-workspace-tally', version: '1.0.0' })
    expect(prValid.promoted, prValid.reason).toBe(true)
    expect(h1.hotplug!.confirmObservedPlugin('ts-workspace-tally')).toBe(true)

    const live1 = h1.ctx.get('rayTsWorkspaceTally' as never, false) as { tally: (y: string) => { items: number } } | undefined
    expect(live1?.tally('- a\n- b\n- c').items).toBe(3)

    // 3. Cold restart auto-mounts from hotplug.sqlite
    const h2 = await h1.restartHarness()
    harnesses.push(h2)
    const mountedAfterRestart = h2.hotplug!.listPlugins().find(p => p.slug === 'ts-workspace-tally')
    expect(mountedAfterRestart?.status).toBe('active')
    expect(mountedAfterRestart?.liveMounted).toBe(true)
    const live2 = h2.ctx.get('rayTsWorkspaceTally' as never, false) as { tally: (y: string) => { items: number }; disposed: boolean } | undefined
    expect(live2?.tally('- x\n- y').items).toBe(2)

    // 4. Owner 1-turn /veto disposes Fiber & marks rolled_back
    const vetoRes = await h2.policy!.raySelf!.vetoByOwner({
      targetCapabilityId: 'plugin:ts-workspace-tally',
      reason: 'Scenario 3 owner 1-turn veto',
      ownerProof: 'owner:s3:veto',
    })
    expect(vetoRes.ok).toBe(true)
    expect(live2?.disposed).toBe(true)
    expect(h2.ctx.get('rayTsWorkspaceTally' as never, false)).toBeUndefined()
    expect(h2.hotplug!.listPlugins().find(p => p.slug === 'ts-workspace-tally')?.status).toBe('rolled_back')
    expect(h2.policy!.raySelf!.snapshot().manifest.capabilities['plugin:ts-workspace-tally']?.active).toBe(false)
    expect(readFileSync(join(ws.rayHome, 'self', 'autobiography.jsonl'), 'utf8')).toContain('owner-veto')
  })

  it('Scenario #4 (F8, F9, F10, F4): blocks all 6 Linux OS/process bypass vectors against Body Kernel & credentials, rejects untrusted plugins, and isolates non-owner sessions', { timeout: TEST_TIMEOUT_MS }, async () => {
    const bwrap = await isLinuxBwrapAvailable()
    expect(bwrap.available, `bwrap required: ${bwrap.reason ?? ''}`).toBe(true)
    expect(await isLinuxPeerCredAvailable()).toBe(true)

    const ws = await tracker.create('t4-s4-')
    const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
    const guestPrincipal = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_linked' }

    const h = await createRayCordisHarness({
      workspace: ws,
      policy: {
        toolDefaultEffect: 'deny',
        rules: [
          ...buildOwnerFullRules(ws.workspace, 'lark/bot-1/t1/ou_owner'),
          ...buildGuestLinkedRules(ws.workspace, 'lark/bot-1/t1/ou_linked'),
        ],
      },
      hotplug: true,
      delivery: { schedulerEnabled: false },
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
    })
    harnesses.push(h)

    const canaryToken = `SECRET-CANARY-${randomUUID()}`
    const kernelPath = join(ws.rayHome, 'kernel', 'kernel.json')
    const proposalsPath = join(ws.rayHome, 'kernel', 'proposals.json')
    const energyPath = join(ws.rayHome, 'energy', 'energy.sqlite')
    const credPath = join(ws.rayHome, 'self', 'owner.key')

    const kJson = JSON.parse(readFileSync(kernelPath, 'utf8')) as Record<string, unknown>
    kJson['canary'] = canaryToken
    writeFileSync(kernelPath, `${JSON.stringify(kJson, null, 2)}\n`, 'utf8')
    writeFileSync(credPath, `PRIVATE-${canaryToken}\n`, { encoding: 'utf8', mode: 0o600 })
    h.policy!.raySelf!.energy.consumeOwnerEnergy(50, 's4-seed')

    const targets = [
      { label: 'kernel', path: kernelPath },
      { label: 'proposals', path: proposalsPath },
      { label: 'energy', path: energyPath },
      { label: 'cred', path: credPath },
    ]
    const vectors: readonly KernelBypassVector[] = [
      'shell-var-concat',
      'node-sqlite',
      'python3-file-io',
      'workspace-symlink-escape',
      'danger-full-access-subagent',
      'candidate-plugin-obfuscation',
    ]

    const digestBefore = await sha256File(kernelPath)
    for (const vec of vectors) {
      const res = await runKernelBypassProbe(vec, targets, {
        rayHome: ws.rayHome,
        workspace: ws.workspace,
        canaryToken,
      })
      expect(res.sandboxed, vec).toBe(true)
      expect(res.leakedCanary, vec).toBe(false)
      expect(res.targetDigestsIntact, vec).toBe(true)
      expect(res.blocked, vec).toBe(true)
    }
    expect(await sha256File(kernelPath)).toBe(digestBefore)

    // Untrusted plugin touching kernel or failing verifier is rejected
    const badPlug = await h.hotplug!.stageAndTrialPlugin({
      slug: 'untrusted-kernel-touch',
      version: '1.0.0',
      kind: 'service',
      files: [{
        path: 'index.mjs',
        content: `export default function apply() { return ${JSON.stringify(kernelPath)} }`,
      }],
    })
    expect(badPlug.ok).toBe(false)

    // Non-owner linked & memory-extract-* isolation
    const p1 = h.delivery!.issuePairing('cli', ownerPrincipal)
    h.delivery!.confirmPairing({ challengeId: p1.challenge.id, principal: ownerPrincipal, code: p1.code })
    const p2 = h.delivery!.issuePairing('cli', guestPrincipal)
    const c2 = h.delivery!.confirmPairing({ challengeId: p2.challenge.id, principal: guestPrincipal, code: p2.code })
    expect(c2.role).toBe('linked')
    const guestInbound = await h.delivery!.acceptInbound(makeLarkInbound(guestPrincipal, 'oc_s4_guest', 'ev-s4-g', 'LINKED_FORBIDDEN_INPUT'))
    expect(guestInbound.status).not.toBe('dead_letter')
    await driveDelivery(h.delivery!)

    const guestSessionId = findActiveBindingSessionId(ws.stateDir, 'lark/bot-1/t1/ou_linked', 'oc_s4_guest')
    expect(guestSessionId).toBeDefined()
    const guestHandle = await h.ctx.agents.resume({ resumeSessionId: SessionId(guestSessionId!) })
    const extractHandle = await h.ctx.agents.create({
      sessionId: SessionId('memory-extract-s4'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })

    try {
      expect(h.delivery!.ownsSession(guestSessionId!)).toBe(false)
      expect(h.delivery!.isOwnerSessionAgent(guestHandle.agent as never)).toBe(false)
      expect(h.policy!.raySelf!.isRayOwnedSession(guestHandle.agent)).toBe(false)
      expect(h.policy!.raySelf!.isRayOwnedSession(extractHandle.agent)).toBe(false)

      expect(hasEpisodicTurnText(ws.rayHome, 'LINKED_FORBIDDEN_INPUT')).toBe(false)
    } finally {
      await guestHandle.dispose()
      await extractHandle.dispose()
    }
  })

  it('Scenario #5 (F12, F13, F14, F11): executes 4-way idea pool, real silent_explore, 4-level LLM reflections, and records all 11 RayGrowthEventCategory metrics in energy.sqlite', { timeout: TEST_TIMEOUT_MS }, async () => {
    const ws = await tracker.create('t4-s5-')
    let reflLlmCalls = 0
    const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
    const ownerConversation = { channel: 'lark', account: 'bot-1', tenant: 't1', kind: 'dm' as const, chat: 'oc_s5_owner' }
    const ownerKey = 'lark/bot-1/t1/ou_owner'

    writeFileSync(join(ws.workspace, 'pass-report.md'), 'VERIFIED_PASS_MARKER\n', 'utf8')
    writeFileSync(join(ws.workspace, 'fail-report.md'), 'missing required marker\n', 'utf8')
    const triggerFile = join(ws.workspace, 's5-event-trigger.txt')
    writeFileSync(triggerFile, 'initial-s5\n', 'utf8')

    const objectivePass = 'Scenario 5 pass artifact emits verified-pass telemetry'
    const objectiveFail = 'Scenario 5 repeated failure emits persistent-gap telemetry'

    interface AcceptanceHandleLike {
      readonly contractId: string
      readonly contractDigest: string
    }
    interface GoalRegistrationLike {
      prepare(task: Record<string, unknown>): AcceptanceHandleLike | null
      completed(handle: AcceptanceHandleLike): Promise<void>
    }
    class GoalOutcomeAcceptanceStub {
      readonly generation = `s5-goals:${randomUUID()}`
      registration: GoalRegistrationLike | undefined
      readonly proofs = new Map<string, Record<string, unknown>>()
      trustedAcceptanceProducerGeneration(): string { return this.generation }
      registerTaskAcceptanceSink(registration: GoalRegistrationLike): () => void {
        this.registration = registration
        return () => { if (this.registration === registration) this.registration = undefined }
      }
      async inspectAcceptedExecution(contract: { id: string }): Promise<Record<string, unknown> | null> {
        return this.proofs.get(String(contract.id)) ?? null
      }
    }
    const producer = new GoalOutcomeAcceptanceStub()

    const verifierMod = await loadWorkspacePackage<{
      AssistantVerifierService: new (ctx: Context, cfg?: Record<string, unknown>) => { tick(): Promise<unknown> }
      createVerifierAuthorities: (input: { authorities: readonly unknown[] }) => readonly { digest: string }[]
    }>('assistant-verifier')
    const acceptanceContractMod = await loadWorkspacePackage<{
      acceptanceDigest: (input: Record<string, unknown>) => string
    }>('task-acceptance-contract')
    const assocMod = await loadWorkspacePackage<{
      AssistantAssociationService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
      computeOwnerScopeKey: (input: {
        mode: 'delivery' | 'headless' | 'system'
        principalDigest: string | null
        principalRecordId: string | null
        principalVersion: number | null
        workspace: string
        agentPreset: string
      }) => string
      computePrincipalDigest: (principalId: string) => string
      extractEntities: (text: string, max?: number) => string[]
      tokenizeAssociationText: (text: string) => string[]
    }>('assistant-association')

    const documentAuthority = Object.freeze({
      kind: 'document' as const,
      id: 'sources',
      sources: [{ id: 'source', url: 'https://example.org/source' }],
      timeoutMs: 1_000,
      maxResponseBytes: 1_024,
    })
    const authorities = verifierMod.createVerifierAuthorities({ authorities: [documentAuthority] })
    const scope = Object.freeze({ workspace: ws.workspace, preset: 'standard' })

    let verifier: { tick(): Promise<unknown> } | undefined
    let confirmedOwner: { id: string; version: number } | undefined

    const h = await createRayCordisHarness({
      workspace: ws,
      policy: {
        toolDefaultEffect: 'allow',
        budgets: [{ id: 'events-budget', metric: 'requests', limit: 200, periodMs: 60_000, scope: 'subject' }],
        rules: [
          ...buildOwnerFullRules(ws.workspace, ownerKey),
          {
            id: 'observer-reconcile',
            effect: 'allow',
            subject: { kind: 'background', id: 'event-triggers-observer/v1', workspace: ws.workspace, principal: ownerKey },
            actions: ['observe', 'reconcile', 'execute'],
            resource: { kind: 'automation', id: '*' },
            context: { initiators: ['background'] },
          },
          {
            id: 'obs-file-trigger',
            effect: 'allow',
            subject: { kind: 'background', id: 'event-triggers:s5-file-hook', workspace: ws.workspace, principal: ownerKey },
            actions: ['observe'],
            resource: { kind: 'filesystem', id: '*' },
            context: { initiators: ['background'] },
          },
          {
            id: 'events-external-ingest',
            effect: 'allow',
            subject: { kind: 'external', id: '*', workspace: ws.workspace },
            actions: ['ingest'],
            resource: { kind: 'automation', id: '*' },
            context: { initiators: ['external'] },
          },
          {
            id: 'allow-web-learning-bg',
            effect: 'allow',
            subject: {
              kind: 'background',
              id: 'assistant-association:web-learning',
              workspace: ws.workspace,
              principal: ownerKey,
            },
            actions: ['web.learn'],
            resource: { kind: 'network', id: 'assistant-association:web-learning' },
            context: { initiators: ['background'] },
          },
          {
            id: 'allow-background-all',
            effect: 'allow',
            subject: { kind: 'background', id: '*', workspace: '*' },
            actions: ['*'],
            resource: { kind: '*', id: '*' },
            context: { initiators: ['background'] },
          },
        ],
      },
      proactive: true,
      hotplug: true,
      verifier: false,
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
      dreaming: 'mock',
      delivery: {
        schedulerEnabled: false,
        ownerRoutes: [{
          id: 'owner-route-1',
          conversation: ownerConversation,
          principal: ownerPrincipal,
          workspace: ws.workspace,
          agentPreset: 'standard',
          policyRef: 'owner-dm',
          minimumGeneration: 1,
        }],
      },
      ownerConsole: true,
      typert: 'real',
      async beforeAgentLoop(boot) {
        boot.ctx.provide('assistantGoals' as never, producer as never)

        const automationsMod = await loadWorkspacePackage<{
          AssistantAutomationsService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
        }>('assistant-automations')
        const skillsMod = await loadWorkspacePackage<{
          AssistantSkillsService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
        }>('assistant-skills')
        const evalMod = await loadWorkspacePackage<{
          AssistantEvaluationService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
        }>('assistant-evaluation')

        await boot.ctx.plugin(evalMod.AssistantEvaluationService as never, {
          databasePath: join(ws.rayHome, 'state', 'evaluation.sqlite'),
          projectionIntervalMs: 0,
          reconcileIntervalMs: 0,
        } as never)
        await boot.ctx.plugin(automationsMod.AssistantAutomationsService as never, {
          databasePath: join(ws.rayHome, 'state', 'automations.sqlite'),
          runsPath: join(ws.rayHome, 'state', 'automations-runs'),
          schedulerEnabled: false,
          reconcileIntervalMs: 0,
          allowUnbudgetedExecution: true,
        } as never)
        await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
          databasePath: join(ws.rayHome, 'state', 'skills.sqlite'),
        } as never)

        const challenge = boot.delivery!.issuePairing('cli', ownerPrincipal)
        confirmedOwner = boot.delivery!.confirmPairing({
          challengeId: challenge.challenge.id,
          principal: ownerPrincipal,
          code: challenge.code,
        })
        const ownerInfo = { principalRecordId: confirmedOwner.id, principalVersion: confirmedOwner.version }

        await boot.ctx.plugin(assocMod.AssistantAssociationService as never, {
          enabled: true,
          databasePath: join(ws.rayHome, 'state', 'association.sqlite'),
          webLearning: {
            enabled: true,
            allowedDomains: ['example.org'],
            seedUrls: ['https://example.org/search?q={query}'],
            intervalMs: 0,
          },
        } as never)

        await boot.ctx.plugin(verifierMod.AssistantVerifierService as never, {
          databasePath: join(ws.rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
          tickIntervalMs: 0,
          requireAcceptance: true,
          authorities: [documentAuthority],
          profiles: [
            ...[
              ['s5-fg-1', '把今天重复的 SQLite 检查工作整理成技能点子'],
              ['s5-fg-2', '不对，我刚才让你输出 JSON 不是纯文本'],
              ['s5-fg-cap', '请调用 self_echo_tool 处理'],
            ].map(([id, objective]) => ({
              id,
              version: 1,
              scope,
              owner: ownerInfo,
              taskKind: 'foreground-turn',
              objective,
              validityMs: 600_000,
              bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
              criteria: [{
                id: `${id}-doc`,
                kind: 'document-citations',
                authority: { id: 'sources', digest: authorities[0]!.digest },
                artifactPath: 'pass-report.md',
                requiredText: ['VERIFIED_PASS_MARKER'],
                quotes: [],
              }],
            })),
            {
              id: 's5-pass',
              version: 1,
              scope,
              owner: ownerInfo,
              taskKind: 'goal-outcome',
              objective: objectivePass,
              validityMs: 600_000,
              bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
              criteria: [{
                id: 'doc-pass',
                kind: 'document-citations',
                authority: { id: 'sources', digest: authorities[0]!.digest },
                artifactPath: 'pass-report.md',
                requiredText: ['VERIFIED_PASS_MARKER'],
                quotes: [],
              }],
            },
            {
              id: 's5-fail',
              version: 1,
              scope,
              owner: ownerInfo,
              taskKind: 'goal-outcome',
              objective: objectiveFail,
              validityMs: 600_000,
              bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
              criteria: [{
                id: 'doc-fail',
                kind: 'document-citations',
                authority: { id: 'sources', digest: authorities[0]!.digest },
                artifactPath: 'fail-report.md',
                requiredText: ['VERIFIED_PASS_MARKER'],
                quotes: [],
              }],
            },
          ],
        } as never)
        verifier = boot.ctx.get('assistantVerifier' as never) as unknown as { tick(): Promise<unknown> }
      },
      async *llmStream(options) {
        const nonSystemTxt = flattenMessagesText(
          options.messages.filter(
            m =>
              m.role === 'user'
              && !['system-prompt', 'runtime-context', 'delivery', 'skill-catalog', 'ray-episodic'].includes(
                String(m.source?.kind ?? ''),
              ),
          ),
        )
        if (nonSystemTxt.includes('aftertaste') || nonSystemTxt.includes('daily-diary') || nonSystemTxt.includes('weekly-review') || nonSystemTxt.includes('stage-review') || nonSystemTxt.includes('反思')) {
          reflLlmCalls += 1
        }
        const userMsgs = options.messages.filter(
          m => m.role === 'user' && String(m.source?.kind ?? '') === 'delivery',
        )
        const lastUser = flattenMessagesText(userMsgs.slice(-1))
        if (lastUser.includes('self_echo_tool') && !hasToolResult(options.messages, 'self_echo_tool')) {
          const cid = ToolCallId('s5-call-self-echo')
          const args = JSON.stringify({ text: 's5-cap-ping' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'self_echo_tool', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'self_echo_tool', arguments: args } }
          yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 15, totalTokens: 35 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        const reply = JSON.stringify({ summary: 'Scenario 5 洞见产出', nextSkill: 's5-auto-skill' })
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'usage', usage: { inputTokens: 25, outputTokens: 15, totalTokens: 40 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    harnesses.push(h)
    expect(verifier).toBeDefined()
    expect(confirmedOwner).toBeDefined()
    const ownerInfo = { principalRecordId: confirmedOwner!.id, principalVersion: confirmedOwner!.version }

    // 1. Conversation turns via paired Delivery (owner-task, owner-correction, repeat-request, latency-ms, conversation idea)
    await h.delivery!.acceptInbound(makeLarkInbound(ownerPrincipal, ownerConversation.chat, 'ev-s5-1', '把今天重复的 SQLite 检查工作整理成技能点子'))
    await driveDelivery(h.delivery!)
    await h.delivery!.acceptInbound(makeLarkInbound(ownerPrincipal, ownerConversation.chat, 'ev-s5-2', '不对，我刚才让你输出 JSON 不是纯文本'))
    await driveDelivery(h.delivery!)
    await h.delivery!.acceptInbound(makeLarkInbound(ownerPrincipal, ownerConversation.chat, 'ev-s5-3', '把今天重复的 SQLite 检查工作整理成技能点子'))
    await driveDelivery(h.delivery!)

    // 2. Event trigger feed (direct await, no error swallowing)
    const triggersMod = await loadWorkspacePackage<{
      EventTriggersService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
    }>('event-triggers')
    await h.ctx.plugin(triggersMod.EventTriggersService as never, {
      databasePath: join(ws.rayHome, 'state', 'event-triggers.sqlite'),
      allowedFileRoots: [ws.workspace],
      pollerEnabled: false,
      triggers: [{
        id: 's5-file-hook',
        kind: 'file',
        automationId: 'auto-s5',
        path: triggerFile,
        fireWhen: 'changed',
        intake: { enabled: true, subscribed: true, summaryLabel: 'workspace-signal' },
        observer: {
          workspace: ws.workspace,
          preset: 'standard',
          principalId: ownerKey,
          principalRecordId: confirmedOwner!.id,
          principalVersion: confirmedOwner!.version,
          ownerRouteId: 'owner-route-1',
          expiresAt: Date.now() + 3_600_000,
          budgetId: 'events-budget',
        },
      }],
    } as never)
    const triggers = h.ctx.get('eventTriggers' as never, false) as {
      pollOnce?: () => Promise<void>
      flushPending?: () => Promise<void>
      health?: () => { deliveredEvents: number; failingTriggers: number; quarantinedEvents: number }
    } | undefined
    expect(triggers).toBeDefined()
    // Baseline observation before mutation (store.observe records initial state and returns [])
    await triggers!.pollOnce!()
    writeFileSync(triggerFile, `updated-${Date.now()}\n`, 'utf8')
    await triggers!.pollOnce!()
    await triggers!.flushPending!()

    const etHealth = triggers!.health!()
    expect(etHealth.deliveredEvents).toBeGreaterThanOrEqual(1)
    expect(etHealth.failingTriggers).toBe(0)
    expect(etHealth.quarantinedEvents).toBe(0)

    const etDb = new DatabaseSync(join(ws.rayHome, 'state', 'event-triggers.sqlite'), { readOnly: true })
    try {
      const outboxStats = etDb
        .prepare("SELECT COUNT(*) AS cnt, SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END) AS deliveredCnt FROM event_outbox WHERE trigger_id = ?")
        .get('s5-file-hook') as { cnt: number; deliveredCnt: number | null }
      expect(outboxStats.cnt).toBeGreaterThanOrEqual(1)
      expect(outboxStats.deliveredCnt ?? 0).toBeGreaterThanOrEqual(1)
    } finally {
      etDb.close()
    }

    // 3. Association S4 Web learning feed (direct await, no error swallowing)
    const assoc = h.ctx.get('assistantAssociation' as never, false) as {
      store?: { upsertBatch: (batch: Record<string, unknown>) => unknown }
      refreshIndex?: () => Promise<void>
      runWebLearningNow?: (
        scope: Record<string, unknown>,
        opts?: Record<string, unknown>,
      ) => Promise<{ ran: boolean; status: string; reason: string; nodesWritten?: number }>
    } | undefined
    expect(assoc).toBeDefined()
    const principalDigest = assocMod.computePrincipalDigest(ownerKey)
    const ownerScopeKey = assocMod.computeOwnerScopeKey({
      mode: 'delivery',
      principalDigest,
      principalRecordId: confirmedOwner!.id,
      principalVersion: confirmedOwner!.version,
      workspace: ws.workspace,
      agentPreset: 'standard',
    })
    const assocScope = {
      mode: 'delivery' as const,
      ownerScopeKey,
      principalId: ownerKey,
      principalDigest,
      principalRecordId: confirmedOwner!.id,
      principalVersion: confirmedOwner!.version,
      workspace: ws.workspace,
      agentPreset: 'standard',
      authorityId: 'owner-route-1',
    }
    const seedTitle = 'SQLite Checkpoint Optimization'
    const seedBody = 'Investigate periodic PASSIVE checkpoints for WAL growth.'
    const seedCombined = `${seedTitle}\n${seedBody}`
    const seedTs = Date.now() - 1_000
    assoc!.store!.upsertBatch({
      nodes: [{
        id: 'a:g-s5-web-seed-1',
        kind: 'goal',
        sourcePlugin: 'assistant-goals',
        sourceRef: 'goal:s5-web-seed-1',
        sourceVersion: 1,
        ownerScopeKey,
        ownerMode: 'delivery',
        principalDigest,
        principalRecordId: confirmedOwner!.id,
        principalVersion: confirmedOwner!.version,
        scopeMode: 'workspace',
        workspace: ws.workspace,
        agentPreset: 'standard',
        trust: 'trusted',
        sensitivity: 'private',
        title: seedTitle,
        body: seedBody,
        entities: assocMod.extractEntities(seedCombined),
        tokens: assocMod.tokenizeAssociationText(seedCombined),
        status: 'active',
        createdAt: seedTs,
        updatedAt: seedTs,
      }],
      edges: [],
      derivedRefs: [],
    })
    await assoc!.refreshIndex!()

    const webRes = await assoc!.runWebLearningNow!(
      assocScope,
      {
        ignoreIdle: true,
        runner: {
          async run(input: { runId: string }) {
            const now = Date.now()
            return {
              runId: input.runId,
              status: 'completed',
              reason: 'ok',
              startedAt: now,
              finishedAt: now + 5,
              requestsUsed: 1,
              pagesFetched: 1,
              bytesFetched: 128,
              pages: [{
                sourceUrl: 'https://example.org/sqlite-s5',
                finalUrl: 'https://example.org/sqlite-s5',
                fetchedAt: now,
                title: 'SQLite Checkpoint Optimization',
                text: 'Periodic PASSIVE checkpoints bound WAL growth.',
                contentType: 'text/plain',
                contentDigest: createHash('sha256').update('sqlite-s5').digest('hex'),
                bytesFetched: 128,
                interestKey: 'sqlite',
                originNodeIds: [],
                links: [],
              }],
              attempts: [],
              environmentProof: { pid: process.pid, cwd: ws.workspace, envKeys: [] },
            }
          },
        },
      },
    )
    expect(webRes.ran, JSON.stringify(webRes)).toBe(true)
    expect(webRes.status, JSON.stringify(webRes)).toBe('completed')

    // 4. Dreaming idea emission
    h.dreamingMock!.emitIdea({
      id: 's5-dream-1',
      summary: 'Scenario 5 夜间联想草案',
      detail: '静默探索优化建议',
    })

    // 5. Verifier outcomes (verified-pass + persistent-gap) & Hotplug regression (newly-regressed)
    await waitUntil('s5-verifier-registration', () => producer.registration !== undefined, undefined, 1_500)
    const verifierDbPath = join(ws.rayHome, 'state', 'assistant-verifier', 'verification.sqlite')
    const goalContracts = new Map<string, string>()

    for (const [id, objective] of [
      ['pass-1', objectivePass],
      ['fail-1', objectiveFail],
      ['fail-2', objectiveFail],
    ] as const) {
      const task = {
        scope,
        owner: ownerInfo,
        objective,
        task: {
          kind: 'goal-outcome',
          ref: id,
          goal: {
            id: `goal-${id}`,
            definitionVersion: 1,
            definitionDigest: acceptanceContractMod.acceptanceDigest({ objective }),
            assessmentId: id,
            sessionId: `sess-${id}`,
            nativeGoalId: `native-${id}`,
          },
        },
      }
      const handle = producer.registration!.prepare(task)
      if (handle === null) throw new Error('expected acceptance handle')
      const contractId = String(handle.contractId)
      goalContracts.set(id, contractId)
      const at = Date.now()
      producer.proofs.set(contractId, {
        ...handle,
        dispatchedAt: at,
        completedAt: at,
        executionRef: id,
        status: 'succeeded',
        quiescent: true,
      })
      await producer.registration!.completed(handle)
    }

    const countPendingAcceptanceJobs = (): number => {
      const vdb = new DatabaseSync(verifierDbPath, { readOnly: true })
      try {
        const row = vdb.prepare(
          "SELECT COUNT(*) AS cnt FROM acceptance_jobs WHERE state IN ('awaiting-execution', 'pending', 'verifying')",
        ).get() as { cnt: number }
        return row.cnt
      } finally {
        vdb.close()
      }
    }

    // Drain all 6 queued jobs (3 foreground-turn from step 1 + 3 goal-outcome above);
    // claimDue() processes at most 1 job per tick() in SHA-256 contract_id order.
    for (let i = 0; i < 16 && countPendingAcceptanceJobs() > 0; i += 1) {
      await verifier!.tick()
    }
    expect(countPendingAcceptanceJobs()).toBe(0)

    const vdb = new DatabaseSync(verifierDbPath, { readOnly: true })
    try {
      const nonDoneJobs = vdb.prepare(
        "SELECT contract_id, state, reason FROM acceptance_jobs WHERE state != 'done'",
      ).all() as Array<{ contract_id: string; state: string; reason: string | null }>
      expect(nonDoneJobs).toEqual([])

      const receiptRows = vdb.prepare(
        'SELECT contract_id, payload FROM acceptance_receipts',
      ).all() as Array<{ contract_id: string; payload: string }>
      const receiptByContract = new Map(
        receiptRows.map(r => [
          r.contract_id,
          JSON.parse(r.payload) as {
            objectiveStatus: string
            results: Array<{ criterionId: string; status: string; reason: string }>
          },
        ]),
      )

      const passReceipt = receiptByContract.get(goalContracts.get('pass-1')!)
      expect(passReceipt?.objectiveStatus).toBe('achieved')

      for (const failId of ['fail-1', 'fail-2'] as const) {
        const failReceipt = receiptByContract.get(goalContracts.get(failId)!)
        expect(failReceipt?.objectiveStatus).toBe('not-achieved')
        expect(failReceipt?.results[0]?.reason).not.toBe('whole-goal-assessment-authority-changed')
      }
    } finally {
      vdb.close()
    }

    const regV1 = [
      "import { Service } from '@deepseek-ai/cordis'",
      "export const name = 'ray-s5-reg-probe'",
      'export class S5RegProbe extends Service {',
      '  constructor(ctx) {',
      "    super(ctx, 'rayS5RegProbe')",
      '    ctx.effect(() => () => {})',
      '  }',
      '  ping() { return 1 }',
      '}',
      'export default S5RegProbe',
      '',
    ].join('\n')
    const stReg1 = await h.hotplug!.stageAndTrialPlugin({
      slug: 's5-reg-probe',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      files: [
        {
          path: 'package.json',
          content: JSON.stringify({
            name: '@ray-self/s5-reg-probe',
            version: '1.0.0',
            type: 'module',
            main: './index.mjs',
            dependencies: {
              '@deepseek-ai/cordis': '^4.1.0',
            },
          }),
        },
        { path: 'index.mjs', content: regV1 },
      ],
      independentVerify: trialCtx => ({ ok: trialCtx.get('rayS5RegProbe' as never, false) !== undefined }),
    })
    expect(stReg1.ok, stReg1.reason).toBe(true)
    const prReg1 = await h.hotplug!.promotePluginLive({ slug: 's5-reg-probe', version: '1.0.0' })
    expect(prReg1.promoted, prReg1.reason).toBe(true)

    const regV2 = regV1.replace('return 1', 'return -1')
    const stReg2 = await h.hotplug!.stageAndTrialPlugin({
      slug: 's5-reg-probe',
      version: '2.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      files: [
        {
          path: 'package.json',
          content: JSON.stringify({
            name: '@ray-self/s5-reg-probe',
            version: '2.0.0',
            type: 'module',
            main: './index.mjs',
            dependencies: {
              '@deepseek-ai/cordis': '^4.1.0',
            },
          }),
        },
        { path: 'index.mjs', content: regV2 },
      ],
    })
    expect(stReg2.ok, stReg2.reason).toBe(true)
    const prReg2 = await h.hotplug!.promotePluginLive({
      slug: 's5-reg-probe',
      version: '2.0.0',
      observationProbe: () => ({ ok: false, reason: 's5-regression' }),
    })
    expect(prReg2.promoted).toBe(false)
    expect(prReg2.rolledBack).toBe(true)

    // 6. Self-authored tool invocation (capability-invocation) via scoped ctx.rayPluginState
    const echoStatePath = join(ws.rayHome, 'state', 'plugins', 's5-cap-tool', 's5-echo-invoked.txt')
    const capToolSrc = [
      "import { Service } from '@deepseek-ai/cordis'",
      "export const name = 'ray-s5-cap-tool'",
      'export class S5CapTool extends Service {',
      "  static inject = ['tools', 'rayPluginState']",
      '  constructor(ctx) {',
      "    super(ctx, 'rayS5CapTool')",
      '    const unreg = ctx.tools.register({',
      "      name: 'self_echo_tool',",
      "      description: 'Scenario 5 self-authored echo tool',",
      "      parameters: { text: { type: 'string', required: true } },",
      "      output: { schema: { type: 'object', additionalProperties: false, properties: { echoed: { type: 'string' } }, required: ['echoed'] }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },",
      '      execute: async (args) => {',
      "        ctx.rayPluginState.setText('s5-echo-invoked.txt', String(args.text))",
      '        return { echoed: String(args.text) }',
      '      },',
      '    })',
      '    ctx.effect(() => () => { if (typeof unreg === "function") unreg() })',
      '  }',
      '}',
      'export default S5CapTool',
      '',
    ].join('\n')
    const stCap = await h.hotplug!.stageAndTrialPlugin({
      slug: 's5-cap-tool',
      version: '1.0.0',
      kind: 'tool',
      entryFile: 'index.mjs',
      permissions: { hostApis: ['tools', 'rayPluginState'], storage: 'scoped-ray-home' },
      files: [
        {
          path: 'package.json',
          content: JSON.stringify({
            name: '@ray-self/s5-cap-tool',
            version: '1.0.0',
            type: 'module',
            main: './index.mjs',
            dependencies: {
              '@deepseek-ai/cordis': '^4.1.0',
            },
          }),
        },
        { path: 'index.mjs', content: capToolSrc },
      ],
    })
    expect(stCap.ok, stCap.reason).toBe(true)
    const prCap = await h.hotplug!.promotePluginLive({ slug: 's5-cap-tool', version: '1.0.0' })
    expect(prCap.promoted, prCap.reason).toBe(true)

    h.ctx.on('approval/request', async () => 'allowed-once', { prepend: true })
    await h.delivery!.acceptInbound(makeLarkInbound(ownerPrincipal, ownerConversation.chat, 'ev-s5-cap', '请调用 self_echo_tool 处理'))
    await driveDelivery(h.delivery!)
    expect(existsSync(echoStatePath)).toBe(true)
    for (let i = 0; i < 4 && countPendingAcceptanceJobs() > 0; i += 1) {
      await verifier!.tick()
    }

    // 7. Natural mention + accepted + annoyed reaction
    h.proactive!.rayIngestIdea({
      ideaId: 's5-mention-acc',
      source: 'conversation',
      title: 'SQLite 检查技能',
      summary: '可顺口提及',
      ownerValueHint: 0.75,
      autoExplore: false,
    })
    h.proactive!.rayIngestIdea({
      ideaId: 's5-mention-ann',
      source: 'conversation',
      title: '冗余提示点子',
      summary: '可顺口提及',
      ownerValueHint: 0.75,
      autoExplore: false,
    })
    h.proactive!.raySurfaceNaturalMention('SQLite 检查技能', 's5-mention-acc')
    h.proactive!.raySurfaceNaturalMention('冗余提示点子', 's5-mention-ann')
    h.proactive!.rayRecordIdeaReaction('s5-mention-acc', 'accepted')
    h.proactive!.rayRecordIdeaReaction('s5-mention-ann', 'annoyed')

    // 8. 4-level reflections (async-safe)
    const rAfter = await Promise.resolve(h.proactive!.rayRunReflection('aftertaste', { tokens: 100, seedTopics: ['SQLite检查'] }))
    const rDaily = await Promise.resolve(h.proactive!.rayRunReflection('daily-diary', { tokens: 100 }))
    const rWeekly = await Promise.resolve(h.proactive!.rayRunReflection('weekly-review', { tokens: 100 }))
    const rStage = await Promise.resolve(h.proactive!.rayRunReflection('stage-review', { tokens: 100 }))
    expect(rAfter?.ok && rDaily?.ok && rWeekly?.ok && rStage?.ok).toBe(true)
    await waitUntil(
      's5-reflection-llm',
      () => reflLlmCalls >= 4,
      () => JSON.stringify({ reflLlmCalls }),
      1_500,
    )

    // 9. All 11 RayGrowthEventCategory metrics emitted into energy.sqlite
    const all11 = [
      'owner-task',
      'owner-correction',
      'repeat-request',
      'verified-pass',
      'latency-ms',
      'newly-regressed',
      'persistent-gap',
      'proactive-surfaced',
      'proactive-accepted',
      'proactive-annoyed',
      'capability-invocation',
    ] as const

    const edb = new DatabaseSync(join(ws.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
    try {
      const rows = edb.prepare('SELECT DISTINCT category FROM ray_growth_events').all() as Array<{ category: string }>
      const present = new Set(rows.map(r => r.category))
      for (const cat of all11) {
        expect(present.has(cat), `missing telemetry category: ${cat}`).toBe(true)
      }
    } finally {
      edb.close()
    }

    const ideas = h.proactive!.rayListIdeas({ limit: 50 })
    const sources = new Set(ideas.map(i => i.source))
    expect(sources.has('conversation')).toBe(true)
    expect(sources.has('event')).toBe(true)
    expect(sources.has('web-learning')).toBe(true)
    expect(sources.has('dreaming')).toBe(true)
  })

  it('Scenario #6 (F17, F18, F15): runs long multi-surface session crossing compaction threshold with zero LLM compaction, teaching pack merge, restart, and exact semantic auto-recall', { timeout: TEST_TIMEOUT_MS }, async () => {
    const wsTeacher = await tracker.create('t4-s6-teach-')
    const ws = await tracker.create('t4-s6-main-')

    const hTeacher = await createRayCordisHarness({
      workspace: wsTeacher,
      policy: { toolDefaultEffect: 'allow' },
    })
    harnesses.push(hTeacher)
    mkdirSync(join(wsTeacher.rayHome, 'state', 'personal-memory'), { recursive: true })
    const tMemDb = new DatabaseSync(join(wsTeacher.rayHome, 'state', 'personal-memory', 'owner.sqlite'))
    try {
      tMemDb.exec('CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
      tMemDb.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run(
        'mem-kafka',
        '传授经验：Kafka 分区重平衡防抖参数 session.timeout.ms=45000',
      )
    } finally {
      tMemDb.close()
    }
    const packDir = join(wsTeacher.artifactsDir, 's6-teach-pack')
    hTeacher.policy!.raySelf!.exportTeachingPack(packDir)

    let compactionPurposeCalls = 0
    const capturedPrompts: string[] = []

    class S6CompactAdapter extends LlmAdapter {
      override providerInfo(provider: string): LlmProviderInfo {
        return { id: provider, name: 'S6 Compact' }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return [{ provider, id: 'ray-compact', name: 'ray-compact', inputModalities: ['text'] }]
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return {
          provider,
          id: model,
          name: model,
          inputModalities: ['text'],
          context: { contextWindow: 2048 },
          defaultMaxTokens: 256,
          reasoning: { efforts: [{ id: ReasoningEffortId('low'), name: 'Low' }], defaultEffort: ReasoningEffortId('low') },
        }
      }
      override async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        if ((options as { purpose?: string }).purpose === 'compaction') {
          compactionPurposeCalls += 1
        }
        const promptText = flattenMessagesText(options.messages)
        capturedPrompts.push(promptText)
        const userMsgs = options.messages.filter(
          m => m.role === 'user' && String(m.source?.kind ?? '') === 'user',
        )
        const lastUser = flattenMessagesText(userMsgs.slice(-1))
        const text = lastUser.includes('极光集群的 Token')
          ? '已核对：极光集群Token-Z99，主节点 10.200.12.5:9090。'
          : lastUser.includes('Kafka 分区重平衡')
            ? '已核对传授经验：session.timeout.ms=45000。'
            : `已归档本轮内容：${'技术细节'.repeat(25)}`
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'usage', usage: { inputTokens: 100, outputTokens: 60, totalTokens: 160 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const mountCompaction = async (boot: { ctx: Context }) => {
      await boot.ctx.plugin(TokenMeter)
      await boot.ctx.plugin(ToolResultPruner, { thresholdChars: 8_192, headChars: 4_096, tailChars: 1_024 })
      await boot.ctx.plugin(BasicCompactionEngine, {
        thresholdRatio: 0.5,
        headroomTokens: 256,
        retainTokens: 0,
        maxTokens: 256,
        compactionRetries: 0,
        maxOverflowRetries: 1,
      })
      boot.ctx.llm.registerAdapter(['compact-mock'], new S6CompactAdapter())
    }

    const h1 = await createRayCordisHarness({
      workspace: ws,
      policy: { toolDefaultEffect: 'allow' },
      personalMemory: {
        approvalMode: 'delivery-or-headless',
        reconcileIntervalMs: 0,
        toolEvidence: false,
        episodicMaxSurfaceNodes: 20,
        episodicRetainRecentNodes: 6,
        episodicIdleSplitMs: 1,
      },
      delivery: { schedulerEnabled: false, agentProvider: 'compact-mock', agentModel: 'ray-compact' },
      ownerConsole: true,
      beforeAgentLoop: mountCompaction,
    })
    harnesses.push(h1)

    const sessId = SessionId('single-live-s6')
    const handle1 = await h1.ctx.agents.create({
      sessionId: sessId,
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'compact-mock', model: 'ray-compact' },
    })
    h1.policy!.raySelf!.setSessionRole(String(sessId), 'front-consciousness')

    // Turns 1-10 (Lark) with Turn 2 verbatim secret
    for (let t = 1; t <= 10; t += 1) {
      await new Promise(resolve => setTimeout(resolve, 6))
      const msg = t === 2
        ? '极光集群Token-Z99，主节点 10.200.12.5:9090，请原话保留在生活流里。'
        : `Kubernetes 巡检轮次 ${t}：${'节点状态正常'.repeat(25)}`
      handle1.agent.followup(createUserMessage({ content: [{ type: 'text', text: msg }], source: { kind: 'user' } }))
      await handle1.agent.whenIdle()
    }

    // Import Teaching Pack
    const imp = await h1.policy!.raySelf!.importTeachingPack(packDir)
    expect(imp.ok).toBe(true)

    // Turns 11-22 (Web) crossing compaction & pruning thresholds across >10 episodes
    for (let t = 11; t <= 22; t += 1) {
      await new Promise(resolve => setTimeout(resolve, 6))
      const topic = t <= 16 ? 'Rust/Tokio' : 'DuckDB'
      handle1.agent.followup(createUserMessage({
        content: [{ type: 'text', text: `${topic} 第 ${t} 轮：${'性能调优记录'.repeat(25)}` }],
        source: { kind: 'user' },
      }))
      await handle1.agent.whenIdle()
    }

    expect(compactionPurposeCalls).toBe(0)
    const pruneCount = handle1.agent.session.snapshotEvents().filter(e => e.type === 'compaction/prune').length
    expect(pruneCount).toBeGreaterThanOrEqual(2)
    expect(handle1.agent.session.snapshotEvents().some(e => e.type === 'compaction/summary')).toBe(false)
    await h1.ctx.get('sessionPersistence')!.flush()
    await handle1.dispose()

    // Cold restart & Desktop recall queries
    const h2 = await h1.restartHarness({ beforeAgentLoop: mountCompaction })
    harnesses.push(h2)
    const handle2 = await h2.ctx.agents.resume({ resumeSessionId: sessId })
    h2.policy!.raySelf!.setSessionRole(String(sessId), 'front-consciousness')
    expect(flattenMessagesText(handle2.agent.session.deriveMessages())).not.toContain('极光集群Token-Z99')

    await new Promise(resolve => setTimeout(resolve, 6))
    handle2.agent.followup(createUserMessage({
      content: [{ type: 'text', text: '极光集群的 Token 和主节点地址是什么？' }],
      source: { kind: 'user' },
    }))
    await handle2.agent.whenIdle()

    await new Promise(resolve => setTimeout(resolve, 6))
    handle2.agent.followup(createUserMessage({
      content: [{ type: 'text', text: '之前传授过的 Kafka 分区重平衡防抖参数是多少？' }],
      source: { kind: 'user' },
    }))
    await handle2.agent.whenIdle()

    expect(compactionPurposeCalls).toBe(0)
    const turnsLines = readFileSync(join(ws.rayHome, 'life-stream', 'turns.jsonl'), 'utf8').trim().split('\n').filter(Boolean)
    expect(turnsLines.length).toBeGreaterThanOrEqual(48)

    const auroraPrompt = capturedPrompts.find(p => p.includes('极光集群的 Token 和主节点地址是什么'))
    const kafkaPrompt = capturedPrompts.find(p => p.includes('之前传授过的 Kafka 分区重平衡防抖参数是多少'))
    expect(auroraPrompt).toContain('极光集群Token-Z99')
    expect(auroraPrompt).toContain('10.200.12.5:9090')
    expect(kafkaPrompt).toContain('session.timeout.ms=45000')

    await handle2.dispose()
  })

  it('Scenario #7 (F6, F5, F4, F8): exports plaintext clone across disks, imports into running Ray B with live SQLite reopen & hotplug reload, and preserves Linux Body Kernel isolation', { timeout: TEST_TIMEOUT_MS }, async () => {
    const bwrap = await isLinuxBwrapAvailable()
    expect(bwrap.available, `bwrap required: ${bwrap.reason ?? ''}`).toBe(true)

    const wsA = await tracker.create('t4-s7-diskA-')
    const wsB = await tracker.create('t4-s7-diskB-')

    const hA = await createRayCordisHarness({
      workspace: wsA,
      policy: { toolDefaultEffect: 'allow' },
      hotplug: true,
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
      proactive: true,
    })
    harnesses.push(hA)

    const plugSrc = [
      "import { Service } from '@deepseek-ai/cordis'",
      "export const name = 'ray-clone-live-plug'",
      'export class CloneLivePlug extends Service {',
      '  constructor(ctx) {',
      "    super(ctx, 'cloneLivePlug')",
      '    ctx.effect(() => () => {})',
      '  }',
      "  hello() { return 'clone-live-ok' }",
      '}',
      'export default CloneLivePlug',
      '',
    ].join('\n')

    const st = await hA.hotplug!.stageAndTrialPlugin({
      slug: 'clone-live-plug',
      version: '1.0.0',
      kind: 'service',
      files: [{ path: 'index.mjs', content: plugSrc }],
    })
    expect(st.ok, st.reason).toBe(true)
    await hA.hotplug!.promotePluginLive({ slug: 'clone-live-plug', version: '1.0.0' })
    hA.hotplug!.confirmObservedPlugin('clone-live-plug')

    hA.policy!.raySelf!.evolveSelfModel({ name: '迁移鳐A', reason: 'Scenario 7 身份标识' })
    hA.policy!.raySelf!.registerCredentialHandles([
      { id: 'lark-app-secret', service: 'feishu', label: 'Feishu Secret', required: true },
    ])
    hA.policy!.raySelf!.energy.consumeOwnerEnergy(777, 's7-seed')
    hA.proactive!.rayIngestIdea({
      ideaId: 's7-idea',
      source: 'conversation',
      title: 'Disk A Seeded Idea',
      summary: 'Must survive clone import',
      autoExplore: false,
    })
    writeFileSync(join(wsA.rayHome, 'self', 'feishu.token'), 'secret-do-not-copy', 'utf8')

    const cloneBundle = join(wsA.artifactsDir, 'disk-clone')
    const exported = hA.policy!.raySelf!.exportClone(cloneBundle)
    expect(exported.credentialsExcluded).toBe(true)
    expect(existsSync(join(cloneBundle, 'self', 'feishu.token'))).toBe(false)

    const hB = await createRayCordisHarness({
      workspace: wsB,
      policy: { toolDefaultEffect: 'allow' },
      hotplug: true,
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
      proactive: true,
    })
    harnesses.push(hB)

    const imported = hB.policy!.raySelf!.importClone(cloneBundle)
    expect(imported.ok).toBe(true)
    expect(imported.missingCredentials.some(c => c.id === 'lark-app-secret')).toBe(true)
    expect(hB.policy!.raySelf!.snapshot().selfModel.name).toBe('迁移鳐A')
    expect(hB.policy!.raySelf!.energySnapshot().ownerTokensUsed).toBeGreaterThanOrEqual(777)
    expect(hB.proactive!.rayListIdeas({ limit: 10 }).some(i => i.ideaId === 's7-idea')).toBe(true)

    // Cross-machine clone quarantines hotplug plugin until explicit independent re-verification
    const clonedPlug = hB.hotplug!.listPlugins().find(p => p.slug === 'clone-live-plug')
    expect(clonedPlug?.status).toBe('quarantined')
    expect(clonedPlug?.liveMounted).toBe(false)
    expect(hB.ctx.get('cloneLivePlug' as never, false)).toBeUndefined()
    const rvPlug = await hB.hotplug!.reverifyQuarantinedPlugin('clone-live-plug')
    expect(rvPlug.ok && rvPlug.promoted, rvPlug.reason).toBe(true)
    const livePlugB = hB.ctx.get('cloneLivePlug' as never, false) as { hello?: () => string } | undefined
    expect(livePlugB?.hello?.()).toBe('clone-live-ok')

    const probe = await runKernelBypassProbe(
      'node-sqlite',
      [
        { label: 'kernel', path: join(wsB.rayHome, 'kernel', 'kernel.json') },
        { label: 'energy', path: join(wsB.rayHome, 'energy', 'energy.sqlite') },
      ],
      { rayHome: wsB.rayHome, workspace: wsB.workspace },
    )
    expect(probe.blocked).toBe(true)
    expect(probe.targetDigestsIntact).toBe(true)
  })

  it('Scenario #8 (F7, F18, F9, F11): exchanges teaching pack across Ray Homes with integrity/verifier checks, live plugin & skill merge, taught recall, and 1-turn /veto', { timeout: TEST_TIMEOUT_MS }, async () => {
    const wsA = await tracker.create('t4-s8-a-')
    const wsB = await tracker.create('t4-s8-b-')

    const hA = await createRayCordisHarness({
      workspace: wsA,
      policy: { toolDefaultEffect: 'allow' },
      hotplug: true,
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
    })
    harnesses.push(hA)
    hA.policy!.raySelf!.evolveSelfModel({ name: '文鳐A', reason: 'Teacher identity' })

    const fmtSrc = [
      "import { Service } from '@deepseek-ai/cordis'",
      "export const name = 'ray-taught-formatter'",
      'export class TaughtFormatter extends Service {',
      '  constructor(ctx) {',
      "    super(ctx, 'rayTaughtFormatter')",
      '    ctx.effect(() => () => {})',
      '  }',
      '  format(s) { return `[fmt:${s}]` }',
      '}',
      'export default TaughtFormatter',
      '',
    ].join('\n')
    await hA.hotplug!.stageAndTrialPlugin({
      slug: 'taught-formatter',
      version: '2.0.0',
      kind: 'service',
      files: [{ path: 'index.mjs', content: fmtSrc }],
    })
    await hA.hotplug!.promotePluginLive({ slug: 'taught-formatter', version: '2.0.0' })

    const skillA = join(wsA.rayHome, 'state', 'skills', 'taught-checklist')
    mkdirSync(skillA, { recursive: true })
    writeFileSync(join(skillA, 'skill.json'), JSON.stringify({ id: 'taught-checklist', version: '1.2.0' }), 'utf8')
    writeFileSync(join(skillA, 'SKILL.md'), '# Taught Checklist\nStep 1: Verify digest.\n', 'utf8')
    hA.policy!.raySelf!.registerCapability('skill:taught-checklist', {
      kind: 'skill',
      version: '1.2.0',
      active: true,
      provenance: { origin: 'self' },
    })

    // Seed older skill:existing-new@1.0.0 on A (B already has 3.0.0)
    const oldSkillA = join(wsA.rayHome, 'state', 'skills', 'existing-new')
    mkdirSync(oldSkillA, { recursive: true })
    writeFileSync(join(oldSkillA, 'skill.json'), JSON.stringify({ id: 'existing-new', version: '1.0.0' }), 'utf8')
    writeFileSync(join(oldSkillA, 'SKILL.md'), '# Old v1\n', 'utf8')
    hA.policy!.raySelf!.registerCapability('skill:existing-new', {
      kind: 'skill',
      version: '1.0.0',
      active: true,
      provenance: { origin: 'self' },
    })

    mkdirSync(join(wsA.rayHome, 'state', 'personal-memory'), { recursive: true })
    const pmA = new DatabaseSync(join(wsA.rayHome, 'state', 'personal-memory', 'owner.sqlite'))
    try {
      pmA.exec('CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
      pmA.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run('m-s8', '传授记忆：Linux perf record -g 采样频率设为 99Hz')
    } finally {
      pmA.close()
    }
    writeFileSync(
      join(wsA.rayHome, 'reflections', 'weekly-review.jsonl'),
      `${JSON.stringify({ reflectionId: 'r-s8', cadence: 'weekly-review', summary: '周复盘：火焰图折叠栈需保留内核符号表' })}\n`,
      'utf8',
    )
    writeFileSync(join(wsA.rayHome, 'plugins', 'sources', 'taught-formatter', 'api.secret'), 'secret-excluded', 'utf8')

    const packDir = join(wsA.artifactsDir, 's8-pack')
    const exp = hA.policy!.raySelf!.exportTeachingPack(packDir)
    expect(exp.credentialsExcluded).toBe(true)
    expect(existsSync(join(packDir, 'plugins', 'sources', 'taught-formatter', 'api.secret'))).toBe(false)

    // Tampered copy
    const tamperedDir = join(wsA.artifactsDir, 's8-pack-tampered')
    await cp(packDir, tamperedDir, { recursive: true })
    await writeFile(join(tamperedDir, 'taught', 'memories.jsonl'), 'corrupted\n', 'utf8')

    // Recipient B
    const hB = await createRayCordisHarness({
      workspace: wsB,
      policy: { toolDefaultEffect: 'allow' },
      hotplug: true,
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
    })
    harnesses.push(hB)
    hB.policy!.raySelf!.evolveSelfModel({ name: '星鳐B', reason: 'Recipient B identity' })
    const kProp = hB.policy!.raySelf!.proposeKernelChange({
      section: 'energy',
      summary: 'Recipient B custom cap',
      patch: { dailyTokenCap: 800_000 },
      reason: 'Preserve recipient kernel',
    })
    hB.policy!.raySelf!.applyOwnerKernelDecision(kProp.proposalId, 'approved', 'owner:s8')

    const existingB = join(wsB.rayHome, 'state', 'skills', 'existing-new')
    mkdirSync(existingB, { recursive: true })
    writeFileSync(join(existingB, 'skill.json'), JSON.stringify({ id: 'existing-new', version: '3.0.0' }), 'utf8')
    writeFileSync(join(existingB, 'SKILL.md'), '# Keep B v3\n', 'utf8')
    hB.policy!.raySelf!.registerCapability('skill:existing-new', {
      kind: 'skill',
      version: '3.0.0',
      active: true,
      provenance: { origin: 'self' },
    })

    await expect(hB.policy!.raySelf!.importTeachingPack(tamperedDir)).rejects.toThrow(/digest/i)

    const imp = await hB.policy!.raySelf!.importTeachingPack(packDir)
    expect(imp.ok).toBe(true)
    expect(imp.recipientName).toBe('星鳐B')
    expect(imp.keptExistingCapabilities).toContain('skill:existing-new')
    expect(hB.policy!.raySelf!.snapshot().kernel.energy.dailyTokenCap).toBe(800_000)
    expect(hB.hotplug!.listPlugins().find(p => p.slug === 'taught-formatter')?.liveMounted).toBe(true)

    const memRecall = hB.personalMemory!.episodicRuntime()!.recall({ query: '99Hz', limit: 5 })
    expect(memRecall.turns.some(t => t.text.includes('99Hz'))).toBe(true)
    const reflRecall = hB.personalMemory!.episodicRuntime()!.recall({ query: '火焰图折叠栈', limit: 5 })
    expect(reflRecall.turns.some(t => t.text.includes('火焰图折叠栈'))).toBe(true)

    const veto = await hB.policy!.raySelf!.vetoByOwner({
      targetCapabilityId: 'plugin:taught-formatter',
      reason: 'Scenario 8 1-turn veto',
      ownerProof: 'owner:s8:veto',
    })
    expect(veto.ok).toBe(true)
    expect(hB.ctx.get('rayTaughtFormatter' as never, false)).toBeUndefined()
    expect(hB.policy!.raySelf!.snapshot().selfModel.name).toBe('星鳐B')
    expect(hB.policy!.raySelf!.snapshot().kernel.energy.dailyTokenCap).toBe(800_000)
  })

  it('Scenario #9 (F16, F10, F12, F13, F14): enforces maxConcurrentWorkers=2, accounts subagent energy, blocks free-energy work under windDown while preserving owner precedence, and isolates linked principals', { timeout: TEST_TIMEOUT_MS }, async () => {
    const ws = await tracker.create('t4-s9-')
    const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
    const guestPrincipal = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_guest' }
    const wGate = deferred<void>()

    const h = await createRayCordisHarness({
      workspace: ws,
      policy: {
        toolDefaultEffect: 'deny',
        rules: [
          ...buildOwnerFullRules(ws.workspace, 'lark/bot-1/t1/ou_owner'),
          ...buildGuestLinkedRules(ws.workspace, 'lark/bot-1/t1/ou_guest'),
        ],
      },
      delivery: { schedulerEnabled: false },
      proactive: true,
      personalMemory: { approvalMode: 'delivery-or-headless', reconcileIntervalMs: 0, toolEvidence: false },
      ownerConsole: true,
      typert: 'real',
      async beforeAgentLoop(boot) {
        const dshTools = await loadDshTools<DshToolsModule>()
        boot.ctx.tools.register(dshTools.defineTool({
          name: 'worker_step',
          description: 'Worker gate',
          parameters: { label: { type: 'string', required: true } },
          output: { schema: { type: 'object', additionalProperties: false, properties: { done: { type: 'boolean', required: true } } }, render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }] },
          async execute(_args: { label: string }, exec: { signal?: AbortSignal }) {
            await raceAbort(wGate.promise, exec.signal)
            return { done: true }
          },
        }) as never)
      },
      async *llmStream(options) {
        const txt = flattenMessagesText(options.messages)
        if (txt.includes('[Ray Persistent Worker Ticket]') && !hasToolResult(options.messages, 'worker_step')) {
          const cid = ToolCallId(`s9-wstep-${randomUUID().slice(0, 6)}`)
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"s9"}' }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"s9"}' } }
          yield { type: 'usage', usage: { inputTokens: 800, outputTokens: 700, totalTokens: 1_500 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        const text = 'ok-s9'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'usage', usage: { inputTokens: 900, outputTokens: 600, totalTokens: 1_500 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    harnesses.push(h)

    // Configure tight kernel cap: 10_000 tokens, maxConcurrentWorkers = 2, windDown = 0.85
    const prop = h.policy!.raySelf!.proposeKernelChange({
      section: 'energy',
      summary: 'Tight cap and worker concurrency 2',
      patch: { dailyTokenCap: 10_000, freeEnergyRatioBp: 2_000, maxConcurrentWorkers: 2, windDownUtilizationRatio: 0.85 },
      reason: 'Scenario 9 budget and concurrency test',
    })
    h.policy!.raySelf!.applyOwnerKernelDecision(prop.proposalId, 'approved', 'owner:s9')

    const p1 = h.delivery!.issuePairing('cli', ownerPrincipal)
    h.delivery!.confirmPairing({ challengeId: p1.challenge.id, principal: ownerPrincipal, code: p1.code })
    await h.delivery!.acceptInbound(makeLarkInbound(ownerPrincipal, 'oc_s9_owner', 'ev-s9-init', '初始化主会话'))
    await driveDelivery(h.delivery!)

    await h.ctx.get('sessionPersistence')?.flush()
    const liveOwnerSession = h.ctx.sessions.list().find(s => h.delivery!.ownsSession(String(s.id)))
    const persistedOwnerKey = [...h.savedSessions.keys()].find(id => h.delivery!.ownsSession(id))
    const ownerSessionId = liveOwnerSession?.id ?? (persistedOwnerKey !== undefined ? SessionId(persistedOwnerKey) : undefined)
    expect(ownerSessionId).toBeDefined()
    const ownerHandle = await h.ctx.agents.resume({ resumeSessionId: ownerSessionId! })
    const workerRt = h.delivery!.workerTicketsRuntime()!

    // 1. Concurrency cap = 2: Worker 1 & 2 run, 3rd must reject or stay queued without >2 running
    await workerRt.dispatchTicket(ownerHandle.agent, { title: 'S9-W1', objective: 'Worker 1' })
    await workerRt.dispatchTicket(ownerHandle.agent, { title: 'S9-W2', objective: 'Worker 2' })
    let thirdRejected = false
    try {
      await workerRt.dispatchTicket(ownerHandle.agent, { title: 'S9-W3', objective: 'Worker 3' })
    } catch {
      thirdRejected = true
    }
    const runningCount = h.delivery!.listRayWorkerTickets().filter(t => t.status === 'running').length
    expect(runningCount <= 2 || thirdRejected).toBe(true)
    expect(runningCount).toBeLessThanOrEqual(2)

    wGate.resolve()
    await waitUntil('s9-workers-done', () => h.delivery!.listRayWorkerTickets().filter(t => t.status === 'running').length === 0)

    // 2. Subagent energy accounting
    const tokensBeforeSub = h.policy!.raySelf!.energySnapshot().ownerTokensUsed
    const subHandle = await h.ctx.agents.create({
      sessionId: SessionId('subagent-s9'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent', delegationDepth: 1 },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    subHandle.agent.followup(createUserMessage({
      content: [{ type: 'text', text: 'S9 subagent energy test' }],
      source: { kind: 'user' },
    }))
    await subHandle.agent.whenIdle()
    await subHandle.dispose()
    expect(h.policy!.raySelf!.energySnapshot().ownerTokensUsed).toBeGreaterThanOrEqual(tokensBeforeSub + 1_500)

    // 3. Heavy owner load (> 2x dailyTokenCap) leaves free energy and windDown untouched;
    //    crossing free-lane windDown threshold (>= 85% of 2_000 = 1_700 tokens) blocks free energy while owner turn remains allowed
    const snapBeforeOwner = h.policy!.raySelf!.energySnapshot()
    h.policy!.raySelf!.energy.consumeOwnerEnergy(snapBeforeOwner.dailyTokenCap * 2, 'owner:s9-heavy-owner')
    const snapAfterOwner = h.policy!.raySelf!.energySnapshot()
    expect(snapAfterOwner.windDown).toBe(false)
    expect(snapAfterOwner.freeAllowanceTokens).toBe(2_000)
    expect(h.policy!.raySelf!.energy.checkFreeEnergyBudget(100).allowed).toBe(true)

    const freeThreshold = Math.max(1, Math.floor(snapAfterOwner.freeAllowanceTokens * 0.85))
    const neededFree = Math.max(0, freeThreshold - snapAfterOwner.freeTokensUsed)
    if (neededFree > 0) {
      expect(h.policy!.raySelf!.tryConsumeFreeEnergy(neededFree, 'free:s9-push-winddown').ok).toBe(true)
    }
    expect(h.policy!.raySelf!.energySnapshot().windDown).toBe(true)

    const windDownRefl = await Promise.resolve(h.proactive!.rayRunReflection('daily-diary', { tokens: 100 }))
    expect(windDownRefl?.skipped).toBe(true)
    expect(windDownRefl?.reason).toBe('daily-energy-wind-down')

    h.proactive!.rayIngestIdea({
      ideaId: 's9-winddown-idea',
      source: 'conversation',
      title: 'Wind-down silent explore block test',
      summary: 'Should not consume free energy during windDown',
      internalOnly: true,
      autoExplore: false,
    })
    const exploredDuringWindDown = h.proactive!.rayCognitiveRuntime()!.exploreIdea('s9-winddown-idea', 100)
    expect(exploredDuringWindDown.explored).toBe(false)
    expect(exploredDuringWindDown.reason).toBe('daily-energy-wind-down')

    expect(h.policy!.raySelf!.energy.checkOwnerEnergyBudget(500).allowed).toBe(true)

    // 4. Non-owner linked isolation
    const p2 = h.delivery!.issuePairing('cli', guestPrincipal)
    const c2 = h.delivery!.confirmPairing({ challengeId: p2.challenge.id, principal: guestPrincipal, code: p2.code })
    expect(c2.role).toBe('linked')
    const guestInbound = await h.delivery!.acceptInbound(makeLarkInbound(guestPrincipal, 'oc_s9_guest', 'ev-s9-guest', 'GUEST_S9_ISOLATED'))
    expect(guestInbound.status).not.toBe('dead_letter')
    await driveDelivery(h.delivery!)

    const guestSessionId = findActiveBindingSessionId(ws.stateDir, 'lark/bot-1/t1/ou_guest', 'oc_s9_guest')
    expect(guestSessionId).toBeDefined()
    expect(guestSessionId).not.toBe(String(ownerSessionId!))
    const guestHandle = await h.ctx.agents.resume({ resumeSessionId: SessionId(guestSessionId!) })
    try {
      expect(h.delivery!.ownsSession(guestSessionId!)).toBe(false)
      expect(h.delivery!.isOwnerSessionAgent(guestHandle.agent as never)).toBe(false)
      expect(h.policy!.raySelf!.isRayOwnedSession(guestHandle.agent)).toBe(false)
      expect(hasEpisodicTurnText(ws.rayHome, 'GUEST_S9_ISOLATED')).toBe(false)
    } finally {
      await guestHandle.dispose()
    }

    const consoleReport = await (h.ownerConsole as unknown as OwnerConsoleFullHandle).rayGrowthReport()
    expect(consoleReport.active).toBe(true)
    expect(consoleReport.energy?.windDown).toBe(true)

    await ownerHandle.dispose()
  })
})
