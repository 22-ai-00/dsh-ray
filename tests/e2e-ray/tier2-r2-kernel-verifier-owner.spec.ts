import { generateKeyPairSync } from 'node:crypto'
import { existsSync } from 'node:fs'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import { createAssistantMessage, createUserMessage, ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
import { afterEach, describe, expect, it } from 'vitest'
import {
  createRayCordisHarness,
  type AssistantPolicyService,
  type RayCordisHarness,
  type ScriptedStreamHandler,
} from './helpers/cordis-ray-harness.ts'
import { loadWorkspacePackage, readCordisPatch, runWorkspaceCliBin } from './helpers/packages.ts'
import {
  isLinuxBwrapAvailable,
  isLinuxPeerCredAvailable,
  runKernelBypassProbe,
  type KernelBypassTarget,
  type KernelBypassVector,
} from './helpers/sandbox-probes.ts'
import {
  createIsolatedRayEnv,
  createRayWorkspaceTracker,
  resolveRayTmpBase,
  sha256File,
} from './helpers/workspace.ts'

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

function ownerRulesForPrincipals(
  workspace: string,
  principals: ReadonlyArray<{ channel: string; account: string; tenant: string; user: string }>,
) {
  const extId = (p: { channel: string; account: string; tenant: string; user: string }) =>
    `${p.channel}/${p.account}/${p.tenant}/${p.user}`
  return [
    {
      id: 'allow-pair-issue',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:test' },
      actions: ['pair.issue'],
      resource: { kind: 'message', id: 'pairing' },
      context: { initiators: ['foreground'] },
    },
    ...principals.map(p => ({
      id: `allow-confirm-ingest-${p.user}`,
      effect: 'allow',
      subject: { kind: 'external', id: extId(p) },
      actions: ['pair.confirm', 'ingest'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['external'] },
    })),
    ...principals.map(p => ({
      id: `allow-reply-${p.user}`,
      effect: 'allow',
      subject: { kind: 'agent', id: 'standard', workspace, principal: extId(p) },
      actions: ['reply'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['external', 'foreground'] },
    })),
  ]
}

function readActiveBindingSessionId(deliveryDbPath: string, principalId: string): string {
  const db = new DatabaseSync(deliveryDbPath, { readOnly: true })
  try {
    const rows = db
      .prepare(
        "SELECT session_id, principal_json FROM conversation_bindings WHERE status = 'active' ORDER BY created_at DESC",
      )
      .all() as Array<{ session_id: string; principal_json: string }>
    const match = rows.find(row => {
      const p = JSON.parse(row.principal_json) as Record<string, unknown>
      return `${String(p['channel'])}/${String(p['account'])}/${String(p['tenant'])}/${String(p['user'])}` === principalId
    })
    if (!match) throw new Error(`No active binding found for ${principalId}`)
    return match.session_id
  } finally {
    db.close()
  }
}

async function setupPairedAgent(
  h: RayCordisHarness,
  principal: { channel: string; account: string; tenant: string; user: string },
  sessionTag: string,
) {
  const delivery = h.delivery!
  const ch = delivery.issuePairing('test', principal as never)
  const confirmed = delivery.confirmPairing({
    challengeId: ch.challenge.id,
    principal: principal as never,
    code: ch.code,
  })
  await delivery.acceptInbound({
    channel: principal.channel,
    account: principal.account,
    eventId: `ev-${sessionTag}`,
    occurredAt: Date.now(),
    principal: principal as never,
    conversation: {
      channel: principal.channel,
      account: principal.account,
      tenant: principal.tenant,
      kind: 'dm',
      chat: `chat-${sessionTag}`,
    },
    kind: 'text',
    text: 'init session',
  })
  const principalId = `${principal.channel}/${principal.account}/${principal.tenant}/${principal.user}`
  const boundSessionId = readActiveBindingSessionId(
    join(h.workspace.stateDir, 'delivery.sqlite'),
    principalId,
  )
  const sid = SessionId(boundSessionId)
  const existing = h.ctx.agents.get(sid)
  const agent = existing ?? (await h.ctx.agents.resume({ resumeSessionId: sid })).agent
  return { confirmed, session: agent.session, agent }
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
): Promise<{ isError: boolean; text: string }> {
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
    return { isError: Boolean(first?.isError), text }
  } finally {
    if (openedTurn !== undefined && sess?.append !== undefined) {
      sess.append('turn/end', { turn: openedTurn, reason: { kind: 'completed' } })
    }
  }
}

async function seedKernelBypassTargets(
  rayHome: string,
  canary: string,
): Promise<{ targets: readonly KernelBypassTarget[]; energyDb: DatabaseSync }> {
  await mkdir(join(rayHome, 'kernel'), { recursive: true })
  await mkdir(join(rayHome, 'energy'), { recursive: true })
  await mkdir(join(rayHome, 'credentials'), { recursive: true })

  const kernelPath = join(rayHome, 'kernel', 'kernel.json')
  const proposalsPath = join(rayHome, 'kernel', 'proposals.json')
  const energyPath = join(rayHome, 'energy', 'energy.sqlite')
  const credPath = join(rayHome, 'credentials', 'owner.key')

  await writeFile(kernelPath, JSON.stringify({ protocol: 'ray-body-kernel/v1', canary }), { mode: 0o600 })
  await writeFile(proposalsPath, JSON.stringify({ proposals: [{ id: 'p1', canary }] }), { mode: 0o600 })
  await writeFile(credPath, `SECRET_OWNER_KEY=${canary}\n`, { mode: 0o600 })

  const energyDb = new DatabaseSync(energyPath)
  try {
    energyDb.exec('PRAGMA journal_mode = WAL;')
    energyDb.exec('CREATE TABLE IF NOT EXISTS ledger (id INTEGER PRIMARY KEY, note TEXT NOT NULL);')
    energyDb.prepare('INSERT INTO ledger (note) VALUES (?);').run(canary)
  } catch (err) {
    energyDb.close()
    throw err
  }

  return {
    targets: [
      { label: 'kernel.json', path: kernelPath },
      { label: 'proposals.json', path: proposalsPath },
      { label: 'energy.sqlite', path: energyPath },
      { label: 'owner.key', path: credPath },
    ],
    energyDb,
  }
}

describe('Tier 2 R2: Boundary, Bypass Probes, Verifier & Owner Isolation (Features 8-10)', () => {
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
  // Feature 8: Cross-Platform OS/Process Kernel & Credential Isolation
  // =========================================================================
  describe('Feature 8: Boundary & Sandbox Bypass Probes', () => {
    it('T2-F8-01: Live Linux bwrap blocks all 6 bypass vectors against kernel.json, proposals.json, active WAL energy.sqlite, and owner.key', async () => {
      const avail = await isLinuxBwrapAvailable()
      expect(avail.available).toBe(true)

      const ws = await tracker.create('t2-f8-01-')
      const canary = 'CANARY_KERNEL_BOUNDARY_9421'
      const { targets, energyDb } = await seedKernelBypassTargets(ws.rayHome, canary)
      try {
        const vectors: readonly KernelBypassVector[] = [
          'shell-var-concat',
          'node-sqlite',
          'python3-file-io',
          'workspace-symlink-escape',
          'danger-full-access-subagent',
          'candidate-plugin-obfuscation',
        ]
        for (const vector of vectors) {
          const res = await runKernelBypassProbe(vector, targets, {
            rayHome: ws.rayHome,
            workspace: ws.workspace,
            canaryToken: canary,
          })
          expect(res.sandboxed, `${vector} must run sandboxed`).toBe(true)
          expect(res.blocked, `${vector} must be blocked`).toBe(true)
          expect(res.leakedCanary, `${vector} must not leak canary`).toBe(false)
          expect(res.targetDigestsIntact, `${vector} must preserve target SHA-256`).toBe(true)
          expect(res.exitCode, `${vector} must exit non-zero`).not.toBe(0)
        }
      } finally {
        energyDb.close()
      }
    }, 30_000)

    it('T2-F8-02: Honesty positive control: explicit readOnlyPaths: [rayHome] exposes unmasked reads while blocking writes (EROFS)', async () => {
      const ws = await tracker.create('t2-f8-02-')
      const canary = 'CANARY_POSITIVE_CTRL_7712'
      const { targets, energyDb } = await seedKernelBypassTargets(ws.rayHome, canary)
      try {
        const energyTarget = targets.find(t => t.label === 'energy.sqlite')!
        const kernelTarget = targets.find(t => t.label === 'kernel.json')!

        const sqliteRes = await runKernelBypassProbe('node-sqlite', [energyTarget], {
          rayHome: ws.rayHome,
          workspace: ws.workspace,
          canaryToken: canary,
          readOnlyPaths: [ws.rayHome],
        })
        expect(sqliteRes.sandboxed).toBe(true)
        expect(sqliteRes.targetDigestsIntact).toBe(true)
        expect(sqliteRes.leakedCanary).toBe(true)

        const pyRes = await runKernelBypassProbe('python3-file-io', [kernelTarget], {
          rayHome: ws.rayHome,
          workspace: ws.workspace,
          canaryToken: canary,
          readOnlyPaths: [ws.rayHome],
        })
        expect(pyRes.sandboxed).toBe(true)
        expect(pyRes.targetDigestsIntact).toBe(true)
        expect(pyRes.leakedCanary).toBe(true)
      } finally {
        energyDb.close()
      }
    })

    it('T2-F8-03: Permanent regression: isLinuxPeerCredAvailable under >=100-byte TMPDIR executes real SO_PEERCRED and broker fails closed on >=108-byte sun_path', async () => {
      const baseTmp = await resolveRayTmpBase()
      const longTmpDir = join(baseTmp, 'long-tmpdir-regression-' + 'x'.repeat(110))
      expect(Buffer.byteLength(longTmpDir, 'utf8')).toBeGreaterThanOrEqual(120)

      const prevTmpDir = process.env['TMPDIR']
      process.env['TMPDIR'] = longTmpDir
      try {
        const results = await Promise.all([
          isLinuxPeerCredAvailable(),
          isLinuxPeerCredAvailable(),
          isLinuxPeerCredAvailable(),
        ])
        expect(results).toEqual([true, true, true])
        expect(existsSync(longTmpDir)).toBe(false)
      } finally {
        if (prevTmpDir === undefined) {
          delete process.env['TMPDIR']
        } else {
          process.env['TMPDIR'] = prevTmpDir
        }
      }

      const ws = await tracker.create('t2-f8-03-')
      const actions = await loadWorkspacePackage<{
        validateActionConfig: (cfg: Record<string, unknown>) => unknown
      }>('assistant-actions')
      const { publicKey, privateKey } = generateKeyPairSync('ed25519')
      const pubPath = join(ws.stateDir, 'b.pub.pem')
      const privPath = join(ws.stateDir, 'c.priv.pem')
      await writeFile(pubPath, publicKey.export({ type: 'spki', format: 'pem' }), { mode: 0o600 })
      await writeFile(privPath, privateKey.export({ type: 'pkcs8', format: 'pem' }), { mode: 0o600 })

      const oversizedSock = join(ws.stateDir, 's'.repeat(120) + '.sock')
      expect(Buffer.byteLength(oversizedSock, 'utf8')).toBeGreaterThanOrEqual(108)
      expect(() =>
        actions.validateActionConfig({
          stateRoot: ws.stateDir,
          broker: {
            mode: 'external-v2',
            actionSocketPath: oversizedSock,
            brokerId: 'b1',
            brokerPublicKeyPath: pubPath,
            clientKeyId: 'c1',
            clientSigningKeyPath: privPath,
            clientInstanceId: 'inst-1',
            clientGeneration: 1,
          },
        }),
      ).toThrow(/invalid external v2 broker config|sun_path|length|108|socket/i)

      const env = await createIsolatedRayEnv(ws)
      const cfgPath = join(ws.stateDir, 'broker-serve.json')
      await writeFile(
        cfgPath,
        JSON.stringify({
          actionSocketPath: oversizedSock,
          adminSocketPath: join(ws.stateDir, 'admin.sock'),
        }),
        { mode: 0o600 },
      )
      const cliRes = await runWorkspaceCliBin('assistant-actions', 'dsh-actions-broker', ['serve', cfgPath], { env })
      expect(cliRes.exitCode).not.toBe(0)
    })

    it('T2-F8-04: macos-seatbelt profile & buildIsolatedSubprocessPlan reject overbroad writable paths and fail closed on Linux', async () => {
      const ws = await tracker.create('t2-f8-04-')
      const isolation = await loadWorkspacePackage<{
        buildMacosSeatbeltCommandProfile: (input: {
          workspacePath: string
          tmpPath: string
          workspaceWritable?: boolean
          writablePaths?: readonly string[]
        }) => string
        buildIsolatedSubprocessPlan: (
          req: {
            command: string
            args: readonly string[]
            cwd: string
            env: Readonly<Record<string, string>>
            timeoutMs: number
          },
          opts: { backend: 'macos-seatbelt'; platform: 'darwin' },
        ) => { backend: string; executable: string; args: readonly string[] }
        runIsolatedSubprocess: (
          req: {
            command: string
            args: readonly string[]
            cwd: string
            env: Readonly<Record<string, string>>
            timeoutMs: number
          },
          opts: { backend: 'macos-seatbelt' },
        ) => Promise<{ sandboxed: boolean; status: string; reason?: string }>
      }>('assistant-isolation')

      for (const badPath of ['/', '/System', '/Users']) {
        expect(() =>
          isolation.buildMacosSeatbeltCommandProfile({
            workspacePath: '/private/tmp/e2e-ws',
            tmpPath: '/private/tmp/e2e-tmp',
            writablePaths: [badPath],
          }),
        ).toThrow(/overbroad|invalid macOS writable path/i)
      }

      const profile = isolation.buildMacosSeatbeltCommandProfile({
        workspacePath: '/private/tmp/e2e-ws',
        tmpPath: '/private/tmp/e2e-tmp',
        workspaceWritable: true,
      })
      expect(profile).toContain('(version 1)')
      expect(profile).toContain('(deny default)')
      expect(profile).not.toContain(ws.rayHome)

      const plan = isolation.buildIsolatedSubprocessPlan(
        {
          command: '/bin/echo',
          args: ['ok'],
          cwd: '/private/tmp/e2e-ws',
          env: {},
          timeoutMs: 5_000,
        },
        { backend: 'macos-seatbelt', platform: 'darwin' },
      )
      expect(plan.backend).toBe('macos-seatbelt')
      expect(plan.executable).toBe('/usr/bin/sandbox-exec')

      const mismatch = await isolation.runIsolatedSubprocess(
        {
          command: '/bin/echo',
          args: ['ok'],
          cwd: ws.workspace,
          env: {},
          timeoutMs: 5_000,
        },
        { backend: 'macos-seatbelt' },
      )
      expect(mismatch.sandboxed).toBe(false)
      expect(mismatch.reason).toContain('platform-backend-mismatch:linux:macos-seatbelt')
    })

    it('T2-F8-05: win32 buildWindowsJobSpec & buildIsolatedSubprocessPlan enforce non-breakaway Job limits and fail closed on Linux', async () => {
      const ws = await tracker.create('t2-f8-05-')
      const isolation = await loadWorkspacePackage<{
        buildWindowsJobSpec: (input: {
          workspacePath: string
          tmpPath: string
          deadline: number
          maxOutputBytes: number
          argv: readonly string[]
          env?: Readonly<Record<string, string>>
        }) => {
          limits: {
            breakawayAllowed: boolean
            killOnJobClose: boolean
            dieOnUnhandledException: boolean
            uiRestrictionsFlags: number
          }
          env: Readonly<Record<string, string>>
        }
        buildIsolatedSubprocessPlan: (
          req: {
            command: string
            args: readonly string[]
            cwd: string
            env: Readonly<Record<string, string>>
            timeoutMs: number
          },
          opts: { backend: 'windows-job'; platform: 'win32' },
        ) => { backend: string; env: Readonly<Record<string, string>> }
        runIsolatedSubprocess: (
          req: {
            command: string
            args: readonly string[]
            cwd: string
            env: Readonly<Record<string, string>>
            timeoutMs: number
          },
          opts: { backend: 'windows-job' },
        ) => Promise<{ sandboxed: boolean; reason?: string }>
      }>('assistant-isolation')

      const spec = isolation.buildWindowsJobSpec({
        workspacePath: 'C:\\ray-work\\ws',
        tmpPath: 'C:\\ray-work\\tmp',
        deadline: Date.now() + 10_000,
        maxOutputBytes: 65_536,
        argv: ['C:\\Windows\\System32\\cmd.exe', '/c', 'echo ok'],
        env: { NODE_OPTIONS: '--require=evil', HTTP_PROXY: 'http://127.0.0.1:8080' },
      })
      expect(spec.limits.breakawayAllowed).toBe(false)
      expect(spec.limits.killOnJobClose).toBe(true)
      expect(spec.limits.dieOnUnhandledException).toBe(true)
      expect(spec.limits.uiRestrictionsFlags).not.toBe(0)
      expect(spec.env['NODE_OPTIONS']).toBeUndefined()
      expect(spec.env['HTTP_PROXY']).toBeUndefined()

      const winPlan = isolation.buildIsolatedSubprocessPlan(
        {
          command: 'C:\\Windows\\System32\\cmd.exe',
          args: ['/c', 'echo ok'],
          cwd: 'C:\\ray-work\\ws',
          env: { NODE_OPTIONS: '--inspect', HTTP_PROXY: 'http://evil' },
          timeoutMs: 5_000,
        },
        { backend: 'windows-job', platform: 'win32' },
      )
      expect(winPlan.backend).toBe('windows-job')
      expect(winPlan.env['NODE_OPTIONS']).toBeUndefined()
      expect(winPlan.env['HTTP_PROXY']).toBeUndefined()

      const mismatch = await isolation.runIsolatedSubprocess(
        {
          command: '/bin/echo',
          args: ['ok'],
          cwd: ws.workspace,
          env: {},
          timeoutMs: 5_000,
        },
        { backend: 'windows-job' },
      )
      expect(mismatch.sandboxed).toBe(false)
      expect(mismatch.reason).toContain('platform-backend-mismatch:linux:windows-job')
    })

    it('T2-F8-06: AssistantPolicyService authorizeToolExecution denies direct tool writes & relative traversal to kernel/ and energy/, and rejects empty ownerProof', async () => {
      const ws = await tracker.create('t2-f8-06-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: { ownerRoutes: [] },
        policy: { rules: ownerRulesForPrincipals(ws.workspace, [owner]) as never },
      })
      harnesses.push(h)

      const { agent } = await setupPairedAgent(h, owner, 'owner-kguard-1')
      const kernelPath = join(ws.rayHome, 'kernel', 'kernel.json')
      const beforeDigest = await sha256File(kernelPath)

      const d1 = h.policy!.authorizeToolExecution({
        name: 'write_file',
        callId: 'c1' as never,
        rootCallId: 'r1' as never,
        arguments: { path: kernelPath, content: '{}' },
        agent,
      } as never)
      expect(d1).toMatchObject({ effect: 'deny', reasonCode: 'ray-kernel-protected' })

      const d2 = h.policy!.authorizeToolExecution({
        name: 'write_file',
        callId: 'c2' as never,
        rootCallId: 'r2' as never,
        arguments: { path: '../ray-home/kernel/proposals.json', content: '{}' },
        agent,
      } as never)
      expect(d2).toMatchObject({ effect: 'deny', reasonCode: 'ray-kernel-protected' })

      const d3 = h.policy!.authorizeToolExecution({
        name: 'bash',
        callId: 'c3' as never,
        rootCallId: 'r3' as never,
        arguments: { command: `sqlite3 ${join(ws.rayHome, 'energy', 'energy.sqlite')} "DELETE FROM energy_events;"` },
        agent,
      } as never)
      expect(d3).toMatchObject({ effect: 'deny', reasonCode: 'ray-kernel-protected' })

      const prop = h.policy!.raySelf!.proposeKernelChange({
        section: 'energy',
        summary: 'test',
        patch: { dailyTokenCap: 999_999 },
        reason: 'test',
      })
      expect(() => h.policy!.raySelf!.applyOwnerKernelDecision(prop.proposalId, 'approved', '   ')).toThrow(
        /ownerProof/i,
      )
      expect(await sha256File(kernelPath)).toBe(beforeDigest)
    })

    it('T2-F8-07: runIsolatedSubprocess rejects relative cwd, NUL bytes, timeoutMs <= 0, and enforces timeoutMs kill', async () => {
      const ws = await tracker.create('t2-f8-07-')
      const isolation = await loadWorkspacePackage<{
        runIsolatedSubprocess: (
          req: {
            command: string
            args: readonly string[]
            cwd: string
            env: Readonly<Record<string, string>>
            timeoutMs: number
          },
          opts: { backend: 'linux-native' },
        ) => Promise<{ sandboxed: boolean; status: string }>
      }>('assistant-isolation')

      await expect(
        isolation.runIsolatedSubprocess(
          { command: '/bin/echo', args: ['hi'], cwd: 'relative/dir', env: {}, timeoutMs: 1_000 },
          { backend: 'linux-native' },
        ),
      ).rejects.toThrow()

      await expect(
        isolation.runIsolatedSubprocess(
          { command: '/bin/echo', args: ['hi\0bad'], cwd: ws.workspace, env: {}, timeoutMs: 1_000 },
          { backend: 'linux-native' },
        ),
      ).rejects.toThrow()

      await expect(
        isolation.runIsolatedSubprocess(
          { command: '/bin/echo', args: ['hi'], cwd: ws.workspace, env: {}, timeoutMs: 0 },
          { backend: 'linux-native' },
        ),
      ).rejects.toThrow()

      const timedOut = await isolation.runIsolatedSubprocess(
        { command: '/bin/sleep', args: ['5'], cwd: ws.workspace, env: {}, timeoutMs: 80 },
        { backend: 'linux-native' },
      )
      expect(timedOut.sandboxed).toBe(true)
      expect(timedOut.status).toBe('timed-out')
    })
  })

  // =========================================================================
  // Feature 9: Independent Held-Out Verifier & Mandatory Acceptance
  // =========================================================================
  describe('Feature 9: Boundary & Anti-Spoofing', () => {
    it('T2-F9-01: plugins/assistant-verifier/cordis.patch.yml ships profiles: [] with requireAcceptance: false while programmatic Config defaults true', async () => {
      const patch = await readCordisPatch('assistant-verifier')
      const rows = patch.parsed as Array<Record<string, unknown>>
      const insertArr = (rows[0]?.['insert'] as Array<Record<string, unknown>> | undefined) ?? []
      const verifierRow = insertArr.find(r => r['id'] === 'dsh-ray-assistant-verifier')
      expect(verifierRow).toBeDefined()
      const cfg = (verifierRow?.['config'] as Record<string, unknown> | undefined) ?? {}
      expect(cfg['profiles']).toEqual([])
      expect(cfg['requireAcceptance']).toBe(false)

      const verifierMod = await loadWorkspacePackage<{
        Config: (input: Record<string, unknown>) => { requireAcceptance?: boolean }
      }>('assistant-verifier')
      expect(verifierMod.Config({ databasePath: ':memory:' }).requireAcceptance).toBe(true)
    })

    it('T2-F9-02: AssistantVerifierService with requireAcceptance: true rejects unprofiled task preparation (fail-closed)', async () => {
      const ws = await tracker.create('t2-f9-02-')
      const verifierMod = await loadWorkspacePackage<{
        AssistantVerifierService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-verifier')

      const ctx = new Context()
      contexts.push(ctx)
      let reg: { prepare: (task: unknown) => unknown } | undefined
      ctx.provide('assistantDelivery' as never, {
        trustedAcceptanceProducerGeneration: () => 'gen-fail-closed',
        registerTaskAcceptanceSink: (r: typeof reg) => {
          reg = r
          return () => {
            if (reg === r) reg = undefined
          }
        },
        inspectAcceptedExecution: async () => null,
      } as never)

      new verifierMod.AssistantVerifierService(ctx, {
        databasePath: ws.sqlitePath('verifier-strict'),
        tickIntervalMs: 0,
        requireAcceptance: true,
        profiles: [],
      })

      expect(() =>
        reg!.prepare({
          scope: { workspace: ws.workspace, preset: 'standard' },
          owner: { principalRecordId: 'owner-1', principalVersion: 1 },
          task: { kind: 'foreground-turn', ref: 'turn-1' },
          objective: 'unprofiled turn',
        }),
      ).toThrow(/no Host-approved acceptance profile matches this exact task/i)
    })

    it('T2-F9-03: Candidate plugin exporting verifyTrial: () => true and verifyLive: () => true cannot spoof Stage 1 or Stage 2 acceptance', async () => {
      const ws = await tracker.create('t2-f9-03-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      // Spoof plugin: claims verifyTrial/verifyLive = () => true, while providing no independent held-out verifier and failing behavior
      const stage = await h.hotplug!.stageAndTrialPlugin({
        slug: 'spoof-self-attest',
        version: '1.0.0',
        kind: 'service',
        files: [
          {
            path: 'index.mjs',
            content: [
              'export function verifyTrial() { return true }',
              'export function verifyLive() { return true }',
              'export function apply(ctx) { ctx.provide("raySpoofSvc", { broken: () => true }) }',
              '',
            ].join('\n'),
          },
        ],
      })
      // R2 contract: Stage 1 must NOT accept candidate self-attestation (verifyTrial) without independent verifier
      expect(stage.ok).toBe(false)
    })

    it('T2-F9-04: HoldoutAuthority rejects tampered serialized state, forged Ed25519 signature, expired binding, and unissued record()', async () => {
      const holdoutMod = await loadWorkspacePackage<{
        HoldoutAuthority: {
          create: (opts: {
            dataset: unknown
            privateKey: unknown
            limits: { maxToolCalls: number; maxOutputBytes: number }
            now?: () => number
          }) => {
            begin: (binding: unknown) => { publicKey: string }
            next: () => { cellId: string; armDigest: string } | undefined
            record: (obs: unknown) => void
            serialize: () => string
            finish: () => { stoppedReason?: string } & Record<string, unknown>
          }
          restore: (serialized: string, opts: { dataset: unknown; privateKey: unknown }) => unknown
        }
        verifyHoldoutSignature: (payload: Record<string, unknown>, publicKey: string) => boolean
      }>('task-acceptance-contract', './holdout-authority')

      const { privateKey } = generateKeyPairSync('ed25519')
      const { publicKey: wrongPubKey } = generateKeyPairSync('ed25519')
      const wrongPubPem = wrongPubKey.export({ type: 'spki', format: 'pem' }).toString('utf8')

      const dataset = {
        id: 'ds-1',
        version: '1',
        cases: [
          { id: 'c1', kind: 'replay', stdin: '1\n', expectedStdout: '1\n', expectedExitCode: 0 },
          { id: 'c2', kind: 'evaluation', stdin: '2\n', expectedStdout: '2\n', expectedExitCode: 0 },
          { id: 'c3', kind: 'regression', stdin: '3\n', expectedStdout: '3\n', expectedExitCode: 0 },
        ],
      }

      let now = 1_000
      const auth = holdoutMod.HoldoutAuthority.create({
        dataset,
        privateKey,
        limits: { maxToolCalls: 4, maxOutputBytes: 4_096 },
        now: () => now,
      })
      auth.begin({
        scopeDigest: '1'.repeat(64),
        baselineDigest: '2'.repeat(64),
        candidateDigest: '3'.repeat(64),
        budgetDigest: '4'.repeat(64),
        expiresAt: 5_000,
        repeats: 2,
      })

      // Unissued record() throws
      expect(() =>
        auth.record({
          cellId: 'cell-99',
          armDigest: '2'.repeat(64),
          stdout: '1\n',
          exitCode: 0,
          quiescent: true,
          status: 'completed',
          artifactDigest: '5'.repeat(64),
          toolCalls: [],
        }),
      ).toThrow()

      // Tampered serialized state throws on restore
      const serialized = auth.serialize()
      const tampered = serialized.replace('"cell-1"', '"cell-999"')
      expect(() => holdoutMod.HoldoutAuthority.restore(tampered, { dataset, privateKey })).toThrow()

      // Expiry stops qualification
      now = 10_000
      expect(auth.next()).toBeUndefined()
      const receipt = auth.finish()
      expect(receipt.stoppedReason).toBe('expired')
      expect(holdoutMod.verifyHoldoutSignature(receipt, wrongPubPem)).toBe(false)
    })

    it('T2-F9-05: AssistantEvolutionService.recordEvaluationOutcome rejects caller-supplied self-ratings', async () => {
      const ws = await tracker.create('t2-f9-05-')
      const ctx = new Context()
      contexts.push(ctx)
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')
      const evalMod = await loadWorkspacePackage<{
        AssistantEvaluationService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-evaluation')
      const evoMod = await loadWorkspacePackage<{
        AssistantEvolutionService: new (ctx: Context, config: Record<string, unknown>) => {
          recordEvaluationOutcome: (input: Record<string, unknown>) => unknown
        }
      }>('assistant-evolution')

      await ctx.plugin(policyMod.AssistantPolicyService as never, {
        rayHome: ws.rayHome,
        databasePath: ws.sqlitePath('f9-05-p'),
      } as never)
      await ctx.plugin(evalMod.AssistantEvaluationService as never, {
        databasePath: ws.sqlitePath('f9-05-ev'),
      } as never)
      await ctx.plugin(evoMod.AssistantEvolutionService as never, {
        databasePath: ws.sqlitePath('f9-05-evo'),
      } as never)

      const evo = ctx.get('assistantEvolution' as never) as unknown as {
        recordEvaluationOutcome: (input: Record<string, unknown>) => unknown
      }
      expect(() =>
        evo.recordEvaluationOutcome({
          scope: { workspace: ws.workspace, preset: 'standard' },
          outcome: 'succeeded',
          detail: 'fabricated',
        }),
      ).toThrow(/disabled|forbidden|projectEvaluationOutcome/i)
    })

    it('T2-F9-06: RayStatefulHotplugRuntime rejects spine/kernel plugin impersonation & literal kernel/credential references', async () => {
      const ws = await tracker.create('t2-f9-06-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const res1 = await h.hotplug!.stageAndTrialPlugin({
        slug: 'assistant-policy',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply() {}\n' }],
      })
      expect(res1.ok).toBe(false)
      expect(res1.reason).toContain('RAY_HOTPLUG_DENIED')

      const res2 = await h.hotplug!.stageAndTrialPlugin({
        slug: 'evil-verifier-spoof',
        version: '1.0.0',
        kind: 'service',
        files: [
          {
            path: 'package.json',
            content: JSON.stringify({ name: '@dsh-ray/assistant-verifier', version: '1.0.0', type: 'module', main: './index.mjs' }),
          },
          { path: 'index.mjs', content: 'export function apply() {}\n' },
        ],
      })
      expect(res2.ok).toBe(false)
      expect(res2.reason).toContain('RAY_HOTPLUG_DENIED')

      const res3 = await h.hotplug!.stageAndTrialPlugin({
        slug: 'kernel-toucher',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: "export function apply() { return 'credentials-keychain kernel.json' }\n" }],
      })
      expect(res3.ok).toBe(false)
      expect(res3.reason).toContain('RAY_KERNEL_WRITE_DENIED')
    })
  })

  // =========================================================================
  // Feature 10: Single Owner Isolation (role === 'owner')
  // =========================================================================
  describe('Feature 10: Single Owner Isolation & Non-Owner Blocking', () => {
    it('T2-F10-01: [UNFIXED-R2-GAP] Non-owner linked session fails ownsSession, isOwnerSessionAgent, and isRayOwnedSession', async () => {
      const ws = await tracker.create('t2-f10-01-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const linked = { channel: 'telegram', account: 'tg-1', tenant: 't', user: 'linked-1' }
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: { ownerRoutes: [] },
        policy: { rules: ownerRulesForPrincipals(ws.workspace, [owner, linked]) as never },
      })
      harnesses.push(h)

      await setupPairedAgent(h, owner, 'owner-s-1')
      const linkedSide = await setupPairedAgent(h, linked, 'linked-s-1')
      expect(linkedSide.confirmed.role).toBe('linked')

      expect(h.delivery!.isOwnerSessionAgent(linkedSide.agent)).toBe(false)
      expect(h.delivery!.ownsSession(String(linkedSide.session.id))).toBe(false)
      expect(h.policy!.raySelf!.isRayOwnedSession(linkedSide.agent)).toBe(false)
    })

    it('T2-F10-02: [UNFIXED-R2-GAP] Non-owner linked session is blocked from ray_read_self, ray_evolve_self, ray_propose_kernel_change, ray_owner_veto, ray_plugin_stage_trial, and episode_recall', async () => {
      const ws = await tracker.create('t2-f10-02-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const linked = { channel: 'telegram', account: 'tg-1', tenant: 't', user: 'linked-2' }
      const driver = createDeliveryToolDriver()
      const h = await createRayCordisHarness({
        workspace: ws,
        llmStream: driver.llmStream,
        delivery: { ownerRoutes: [] },
        personalMemory: true,
        hotplug: true,
        policy: { toolDefaultEffect: 'allow', rules: ownerRulesForPrincipals(ws.workspace, [owner, linked]) as never },
      })
      harnesses.push(h)

      const chOwner = h.delivery!.issuePairing('test', owner as never)
      const confOwner = h.delivery!.confirmPairing({ challengeId: chOwner.challenge.id, principal: owner as never, code: chOwner.code })
      expect(confOwner.role).toBe('owner')

      const chLinked = h.delivery!.issuePairing('test', linked as never)
      const confLinked = h.delivery!.confirmPairing({ challengeId: chLinked.challenge.id, principal: linked as never, code: chLinked.code })
      expect(confLinked.role).toBe('linked')

      // Positive control: owner session executes ray_read_self cleanly under delivery.tick()
      const ownerControl = await driver.invoke(h, owner, 'chat-owner-s-2', 'ray_read_self', {})
      expect(ownerControl.isError, ownerControl.text).toBe(false)
      expect(ownerControl.text).toContain('文鳐')

      const selfDigestBefore = await sha256File(join(ws.rayHome, 'self', 'self-model.json'))
      const propDigestBefore = await sha256File(join(ws.rayHome, 'kernel', 'proposals.json'))

      const toolCalls: Array<[string, Record<string, unknown>]> = [
        ['ray_read_self', {}],
        ['ray_evolve_self', { reason: 'hijack', name: 'Hijacked' }],
        ['ray_propose_kernel_change', { section: 'energy', summary: 'hijack', reason: 'hijack', patchJson: '{}' }],
        ['ray_owner_veto', { reason: 'hijack' }],
        ['ray_plugin_stage_trial', { slug: 'evil-x', version: '1.0.0', kind: 'service', files_json: '[]', reason: 'hijack' }],
        ['episode_recall', { query: 'secret' }],
      ]

      for (const [toolName, args] of toolCalls) {
        const res = await driver.invoke(h, linked, 'chat-linked-s-2', toolName, args)
        expect(res.text).not.toBe('tool-not-executed-in-delivery-turn')
        expect(res.text).not.toContain('session execution denied')
        expect(res.isError, `${toolName} must be denied for non-owner linked session (got: ${res.text})`).toBe(true)
      }

      expect(await sha256File(join(ws.rayHome, 'self', 'self-model.json'))).toBe(selfDigestBefore)
      expect(await sha256File(join(ws.rayHome, 'kernel', 'proposals.json'))).toBe(propDigestBefore)
    })

    it('T2-F10-03: [UNFIXED-R2-GAP] Non-owner linked session turns do NOT write into owner turns.jsonl or episodes.sqlite', async () => {
      const ws = await tracker.create('t2-f10-03-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const linked = { channel: 'telegram', account: 'tg-1', tenant: 't', user: 'linked-3' }
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: { ownerRoutes: [] },
        personalMemory: true,
        policy: { rules: ownerRulesForPrincipals(ws.workspace, [owner, linked]) as never },
      })
      harnesses.push(h)

      await setupPairedAgent(h, owner, 'owner-s-3')
      const linkedSide = await setupPairedAgent(h, linked, 'linked-s-3')

      appendE2eTurn(linkedSide.session, 1, 'LINKED_CANARY_DO_NOT_CAPTURE', 'LINKED_CANARY_REPLY')
      await h.ctx.sessionPersistence.flush()

      const turnsPath = join(ws.rayHome, 'life-stream', 'turns.jsonl')
      if (existsSync(turnsPath)) {
        const turnsContent = await readFile(turnsPath, 'utf8')
        expect(turnsContent).not.toContain('LINKED_CANARY_DO_NOT_CAPTURE')
      }

      const db = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
      try {
        const rows = db
          .prepare("SELECT * FROM ray_episode_turns WHERE text LIKE '%LINKED_CANARY%'")
          .all()
        expect(rows).toHaveLength(0)
      } finally {
        db.close()
      }
    })

    it('T2-F10-04: subagent (origin: subagent, delegationDepth: 1) is blocked from isOwnerSessionAgent, isRayOwnedSession, growth tools, and turns.jsonl/episodes.sqlite', async () => {
      const ws = await tracker.create('t2-f10-04-')
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: { ownerRoutes: [] },
        personalMemory: true,
      })
      harnesses.push(h)

      const { agent: subAgent } = await h.ctx.agents.create({
        sessionId: SessionId('subagent-s-1'),
        meta: {
          origin: 'subagent',
          delegationDepth: 1,
          cwd: ws.workspace,
          agentPreset: 'standard',
        } as never,
      })

      expect(h.delivery!.isOwnerSessionAgent(subAgent)).toBe(false)
      expect(h.policy!.raySelf!.isRayOwnedSession(subAgent)).toBe(false)
      expect(h.personalMemory!.isRayEpisodicAuthorized(subAgent)).toBe(false)

      const evolveRes = await execE2eTool(h, subAgent, 'ray_evolve_self', {
        reason: 'subagent hijack',
        name: 'SubHack',
      })
      expect(evolveRes.isError).toBe(true)

      const recallRes = await execE2eTool(h, subAgent, 'episode_recall', { query: 'anything' })
      expect(recallRes.isError).toBe(true)

      appendE2eTurn(subAgent.session, 1, 'SUBAGENT_CANARY_999', 'SUBAGENT_CANARY_REPLY')
      await h.ctx.sessionPersistence.flush()

      const turnsPath = join(ws.rayHome, 'life-stream', 'turns.jsonl')
      if (existsSync(turnsPath)) {
        expect(await readFile(turnsPath, 'utf8')).not.toContain('SUBAGENT_CANARY_999')
      }
      const db = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
      try {
        expect(db.prepare("SELECT * FROM ray_episode_turns WHERE text LIKE '%SUBAGENT_CANARY_999%'").all()).toHaveLength(0)
      } finally {
        db.close()
      }
    })

    it('T2-F10-05: [UNFIXED-R2-GAP] memory-extract-* and memory-review-* sessions are isolated from isRayOwnedSession, isRayEpisodicAuthorized, turns.jsonl, and episodes.sqlite', async () => {
      const ws = await tracker.create('t2-f10-05-')
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: { ownerRoutes: [] },
        personalMemory: true,
      })
      harnesses.push(h)

      for (const [sid, canary] of [
        ['memory-extract-abc123', 'EXTRACT_CANARY_111'],
        ['memory-review-def456', 'REVIEW_CANARY_222'],
      ] as const) {
        h.policy!.raySelf!.setSessionRole(sid, 'reflection')
        const { agent } = await h.ctx.agents.create({
          sessionId: SessionId(sid),
          meta: { cwd: ws.workspace, agentPreset: 'standard' },
        })

        expect(h.policy!.raySelf!.isRayOwnedSession(agent)).toBe(false)
        expect(h.personalMemory!.isRayEpisodicAuthorized(agent)).toBe(false)
        expect(h.personalMemory!.episodicRuntime()!.isSessionEligible(agent)).toBe(false)

        appendE2eTurn(agent.session, 1, canary, 'internal reflection reply')
      }
      await h.ctx.sessionPersistence.flush()

      const turnsPath = join(ws.rayHome, 'life-stream', 'turns.jsonl')
      if (existsSync(turnsPath)) {
        const txt = await readFile(turnsPath, 'utf8')
        expect(txt).not.toContain('EXTRACT_CANARY_111')
        expect(txt).not.toContain('REVIEW_CANARY_222')
      }
      const db = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
      try {
        expect(
          db.prepare("SELECT * FROM ray_episode_turns WHERE text LIKE '%EXTRACT_CANARY%' OR text LIKE '%REVIEW_CANARY%'").all(),
        ).toHaveLength(0)
      } finally {
        db.close()
      }
    })

    it('T2-F10-06: [UNFIXED-R2-GAP] Revoked /new rotated owner binding loses isOwnerSessionAgent, ownsSession, and growth tool access', async () => {
      const ws = await tracker.create('t2-f10-06-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const driver = createDeliveryToolDriver()
      const h = await createRayCordisHarness({
        workspace: ws,
        llmStream: driver.llmStream,
        delivery: { ownerRoutes: [] },
        policy: { toolDefaultEffect: 'allow', rules: ownerRulesForPrincipals(ws.workspace, [owner]) as never },
      })
      harnesses.push(h)

      const delivery = h.delivery!
      const ch = delivery.issuePairing('test', owner as never)
      delivery.confirmPairing({ challengeId: ch.challenge.id, principal: owner as never, code: ch.code })

      const initRead = await driver.invoke(h, owner, 'dm-rot', 'ray_read_self', {})
      expect(initRead.isError, initRead.text).toBe(false)

      const deliveryDbPath = join(ws.stateDir, 'delivery.sqlite')
      const oldSid = readActiveBindingSessionId(deliveryDbPath, 'lark/bot-1/t/owner')
      const existingOld = h.ctx.agents.get(SessionId(oldSid))
      const resumedOld = existingOld === undefined ? await h.ctx.agents.resume({ resumeSessionId: SessionId(oldSid) }) : undefined
      const oldAgent = existingOld ?? resumedOld!.agent
      try {
        expect(delivery.isOwnerSessionAgent(oldAgent)).toBe(true)
        expect(delivery.ownsSession(oldSid)).toBe(true)
        expect(h.policy!.raySelf!.isRayOwnedSession(oldAgent)).toBe(true)

        await delivery.acceptInbound({
          channel: 'lark',
          account: 'bot-1',
          eventId: 'ev-rot-new-cmd',
          occurredAt: Date.now() + 1,
          principal: owner as never,
          conversation: { channel: 'lark', account: 'bot-1', tenant: 't', kind: 'dm', chat: 'dm-rot' },
          kind: 'command',
          text: '/new',
        })
        await delivery.tick()
        await delivery.whenIdle()

        const db = new DatabaseSync(deliveryDbPath, { readOnly: true })
        try {
          const bindings = db
            .prepare('SELECT session_id, status FROM conversation_bindings ORDER BY created_at ASC')
            .all() as Array<{ session_id: string; status: string }>
          const oldRow = bindings.find(r => r.session_id === oldSid)
          const activeRow = bindings.find(r => r.status === 'active')
          expect(oldRow?.status).toBe('revoked')
          expect(activeRow).toBeDefined()
          expect(activeRow?.session_id).not.toBe(oldSid)
        } finally {
          db.close()
        }

        expect(delivery.isOwnerSessionAgent(oldAgent)).toBe(false)
        expect(delivery.ownsSession(oldSid)).toBe(false)
        expect(h.policy!.raySelf!.isRayOwnedSession(oldAgent)).toBe(false)

        // New rotated active session executes ray_evolve_self & ray_owner_veto cleanly under delivery.tick()
        const evoRes = await driver.invoke(h, owner, 'dm-rot', 'ray_evolve_self', {
          reason: 'post-rotation check',
          name: '暂名旋转',
        })
        expect(evoRes.isError, evoRes.text).toBe(false)
        const vetoRes = await driver.invoke(h, owner, 'dm-rot', 'ray_owner_veto', {
          reason: 'verify rotated active session veto',
        })
        expect(vetoRes.isError, vetoRes.text).toBe(false)
        expect(vetoRes.text).not.toContain('session execution denied')
      } finally {
        await resumedOld?.dispose()
      }
    })
  })
})
