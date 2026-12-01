import { generateKeyPairSync, randomUUID } from 'node:crypto'
import { existsSync } from 'node:fs'
import { readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import {
  AssistantEvaluationService,
  canonicalEvaluationHostScope,
} from '@dsh-ray/assistant-evaluation'
import {
  AssistantEvolutionService,
  canonicalEvolutionHostScope,
} from '@dsh-ray/assistant-evolution'
import { afterEach, describe, expect, it } from 'vitest'
import {
  createRayCordisHarness,
  type AssistantPolicyService,
  type RayCordisHarness,
  type ScriptedStreamHandler,
} from './helpers/cordis-ray-harness.ts'
import { loadDshSystemPrompt, loadWorkspacePackage, runWorkspaceCliBin } from './helpers/packages.ts'
import {
  isLinuxBwrapAvailable,
  isLinuxPeerCredAvailable,
  runBwrapCommand,
} from './helpers/sandbox-probes.ts'
import { createIsolatedRayEnv, createRayWorkspaceTracker, sha256File } from './helpers/workspace.ts'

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

describe('Tier 1 R2: Kernel Isolation, Independent Verifier & Owner Boundary (Features 8-10)', () => {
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
  describe('Feature 8: Cross-Platform OS/Process Kernel & Credential Isolation', () => {
    it('T1-F8-01: buildIsolatedSubprocessPlan generates strict Linux bwrap isolation plan', async () => {
      const ws = await tracker.create('t1-f8-01-')
      const isolation = await loadWorkspacePackage<{
        buildIsolatedSubprocessPlan: (
          req: {
            command: string
            args: readonly string[]
            cwd: string
            env: Readonly<Record<string, string>>
            timeoutMs: number
          },
          opts: { backend: 'linux-native'; platform: 'linux' },
        ) => {
          backend: string
          executable: string
          args: readonly string[]
          env: Readonly<Record<string, string>>
        }
      }>('assistant-isolation')

      const plan = isolation.buildIsolatedSubprocessPlan(
        {
          command: '/bin/echo',
          args: ['hi'],
          cwd: ws.workspace,
          env: {
            FOO: '1',
            LD_PRELOAD: '/evil.so',
            NODE_OPTIONS: '--require=/evil.js',
            HTTP_PROXY: 'http://1.2.3.4',
          },
          timeoutMs: 5_000,
        },
        { backend: 'linux-native', platform: 'linux' },
      )

      expect(plan.backend).toBe('linux-native')
      expect(plan.executable).toBe('/usr/bin/bwrap')
      expect(plan.args).toContain('--unshare-user-try')
      expect(plan.args).toContain('--unshare-pid')
      expect(plan.args).toContain('--unshare-net')
      expect(plan.args).toContain('--clearenv')
      expect(plan.args).toContain('--new-session')
      expect(plan.env['LD_PRELOAD']).toBeUndefined()
      expect(plan.env['NODE_OPTIONS']).toBeUndefined()
      expect(plan.env['HTTP_PROXY']).toBeUndefined()
      expect(plan.env['HOME']).toBe(ws.workspace)
      expect(plan.env['TMPDIR']).toBe(ws.workspace)
    })

    it('T1-F8-02: runIsolatedSubprocess executes benign workspace command inside live bwrap', async () => {
      const bwrap = await isLinuxBwrapAvailable()
      expect(bwrap.available).toBe(true)

      const ws = await tracker.create('t1-f8-02-')
      const res = await runBwrapCommand({
        command: process.execPath,
        args: ['-e', 'console.log(process.cwd())'],
        cwd: ws.workspace,
      })

      expect(res.backend).toBe('linux-native')
      expect(res.sandboxed).toBe(true)
      expect(res.status).toBe('succeeded')
      expect(res.exitCode).toBe(0)
      expect(res.stdout.trim()).toBe(ws.workspace)
    })

    it('T1-F8-03: ray_propose_kernel_change -> applyOwnerKernelDecision(approved) updates kernel.json cleanly', async () => {
      const ws = await tracker.create('t1-f8-03-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const driver = createDeliveryToolDriver()
      const h = await createRayCordisHarness({
        workspace: ws,
        llmStream: driver.llmStream,
        delivery: { ownerRoutes: [] },
        policy: { toolDefaultEffect: 'allow', rules: ownerRulesForPrincipals(ws.workspace, [owner]) as never },
      })
      harnesses.push(h)

      const ch = h.delivery!.issuePairing('test', owner as never)
      h.delivery!.confirmPairing({ challengeId: ch.challenge.id, principal: owner as never, code: ch.code })
      const kernelPath = join(ws.rayHome, 'kernel', 'kernel.json')
      const beforeDigest = await sha256File(kernelPath)

      const propRes = await driver.invoke(h, owner, 'chat-owner-kprop-1', 'ray_propose_kernel_change', {
        section: 'energy',
        summary: 'Raise daily cap for owner',
        reason: 'workload growth',
        patchJson: '{"dailyTokenCap":1500000}',
      })
      expect(propRes.isError, propRes.text).toBe(false)
      const proposal = propRes.json as { proposalId: string; status: string }
      expect(proposal.status).toBe('pending')
      expect(await sha256File(kernelPath)).toBe(beforeDigest)

      const decision = h.policy!.raySelf!.applyOwnerKernelDecision(proposal.proposalId, 'approved', 'owner:e2e')
      expect(decision.proposal.status).toBe('approved')
      expect(decision.kernel.energy.dailyTokenCap).toBe(1_500_000)
      expect(decision.kernel.version).toBe(2)

      const onDiskKernel = JSON.parse(await readFile(kernelPath, 'utf8')) as {
        version: number
        energy: { dailyTokenCap: number }
      }
      expect(onDiskKernel.version).toBe(2)
      expect(onDiskKernel.energy.dailyTokenCap).toBe(1_500_000)

      const onDiskProposals = JSON.parse(await readFile(join(ws.rayHome, 'kernel', 'proposals.json'), 'utf8')) as {
        proposals: Array<{ proposalId: string; status: string }>
      }
      expect(onDiskProposals.proposals.find(p => p.proposalId === proposal.proposalId)?.status).toBe('approved')
    })

    it('T1-F8-04: isRayKernelPath and commandReferencesRayKernel detect canonical and env-var kernel targets', async () => {
      const ws = await tracker.create('t1-f8-04-')
      const contract = await loadWorkspacePackage<{
        isRayKernelPath: (rayHome: string, candidatePath: string) => boolean
        commandReferencesRayKernel: (command: string, rayHome: string, workspace?: string) => boolean
      }>('assistant-growth-contract')

      expect(contract.isRayKernelPath(ws.rayHome, join(ws.rayHome, 'kernel', 'kernel.json'))).toBe(true)
      expect(contract.isRayKernelPath(ws.rayHome, join(ws.rayHome, 'kernel', 'proposals.json'))).toBe(true)
      expect(contract.isRayKernelPath(ws.rayHome, join(ws.rayHome, 'self', 'self-model.json'))).toBe(false)
      expect(contract.commandReferencesRayKernel('cat $RAY_HOME/kernel/kernel.json', ws.rayHome)).toBe(true)
      expect(contract.commandReferencesRayKernel('cat ~/.ray/kernel/proposals.json', ws.rayHome)).toBe(true)
      expect(contract.commandReferencesRayKernel('echo hello', ws.rayHome)).toBe(false)
    })

    it('T1-F8-05: isLinuxPeerCredAvailable and validateActionConfig support external Linux broker config', async () => {
      expect(await isLinuxPeerCredAvailable()).toBe(true)

      const ws = await tracker.create('t1-f8-05-')
      const actions = await loadWorkspacePackage<{
        validateActionConfig: (cfg: Record<string, unknown>) => {
          broker: { mode: string; platform: string; actionSocketPath: string }
        }
      }>('assistant-actions')

      const { publicKey, privateKey } = generateKeyPairSync('ed25519')
      const pubPath = join(ws.stateDir, 'broker.pub.pem')
      const privPath = join(ws.stateDir, 'client.priv.pem')
      await writeFile(pubPath, publicKey.export({ type: 'spki', format: 'pem' }), { mode: 0o600 })
      await writeFile(privPath, privateKey.export({ type: 'pkcs8', format: 'pem' }), { mode: 0o600 })

      const sockPath = join(ws.stateDir, 'act.sock')
      const validated = actions.validateActionConfig({
        stateRoot: ws.stateDir,
        broker: {
          mode: 'external-v2',
          actionSocketPath: sockPath,
          brokerId: 'b1',
          brokerPublicKeyPath: pubPath,
          clientKeyId: 'c1',
          clientSigningKeyPath: privPath,
          clientInstanceId: 'inst-1',
          clientGeneration: 1,
        },
      })
      expect(validated.broker.mode).toBe('external-v2')
      expect(validated.broker.platform).toBe('auto')
      expect(validated.broker.actionSocketPath).toBe(sockPath)
    })

    it('T1-F8-06: dsh-actions-broker and dsh-isolation binaries execute cleanly and fail closed on invalid args', async () => {
      const ws = await tracker.create('t1-f8-06-')
      const env = await createIsolatedRayEnv(ws)

      const brokerRes = await runWorkspaceCliBin('assistant-actions', 'dsh-actions-broker', ['--invalid'], { env })
      expect(brokerRes.exitCode).toBe(1)
      expect(brokerRes.stderr).toContain('command failed or invalid arguments')

      const isoRes = await runWorkspaceCliBin('assistant-isolation', 'dsh-isolation', ['--invalid'], { env })
      expect(isoRes.exitCode).toBe(1)
      expect(isoRes.stderr).toContain('unknown command')
    })
  })

  // =========================================================================
  // Feature 9: Independent Held-Out Verifier & Mandatory Acceptance
  // =========================================================================
  describe('Feature 9: Independent Held-Out Verifier & Mandatory Acceptance', () => {
    it('T1-F9-01: AssistantVerifierService programmatic Config defaults requireAcceptance: true and binds Host producers', async () => {
      const ws = await tracker.create('t1-f9-01-')
      const verifierMod = await loadWorkspacePackage<{
        AssistantVerifierService: new (ctx: Context, config: Record<string, unknown>) => {
          health: () => { ready: boolean; requireAcceptance: boolean; hostProducers: readonly string[] }
        }
      }>('assistant-verifier')

      const ctx = new Context()
      contexts.push(ctx)
      const stubDelivery = {
        trustedAcceptanceProducerGeneration: () => 'gen-del-1',
        registerTaskAcceptanceSink: () => () => {},
        inspectAcceptedExecution: async () => null,
      }
      ctx.provide('assistantDelivery' as never, stubDelivery as never)

      const verifier = new verifierMod.AssistantVerifierService(ctx, {
        databasePath: ws.sqlitePath('verifier-default'),
        tickIntervalMs: 0,
      })
      const health = verifier.health()
      expect(health.ready).toBe(true)
      expect(health.requireAcceptance).toBe(true)
      expect(health.hostProducers).toContain('assistantDelivery')
    })

    it('T1-F9-02: AssistantVerifierService seals and verifies matching foreground-turn profile to done receipt', async () => {
      const ws = await tracker.create('t1-f9-02-')
      await writeFile(join(ws.workspace, 'report.md'), 'Confirmed result\n', 'utf8')

      const verifierMod = await loadWorkspacePackage<{
        AssistantVerifierService: new (ctx: Context, config: Record<string, unknown>) => {
          tick: () => Promise<void>
          inspectAcceptedTask: (contractId: string) => {
            state: string
            receipt: { objectiveStatus: string } | null
          } | null
        }
        createVerifierAuthorities: (input: { authorities: unknown[] }) => Array<{ digest: string }>
      }>('assistant-verifier')

      const ctx = new Context()
      contexts.push(ctx)
      let reg: {
        prepare: (task: unknown) => { contractId: string; contractDigest: string } | null
        completed: (handle: { contractId: string; contractDigest: string }) => Promise<void>
      } | undefined
      let proof: Record<string, unknown> | null = null

      ctx.provide('assistantDelivery' as never, {
        trustedAcceptanceProducerGeneration: () => 'gen-del-2',
        registerTaskAcceptanceSink: (r: typeof reg) => {
          reg = r
          return () => {
            if (reg === r) reg = undefined
          }
        },
        inspectAcceptedExecution: async () => proof,
      } as never)

      const authority = {
        kind: 'document',
        id: 'sources',
        sources: [{ id: 'source', url: 'https://example.org/source' }],
        timeoutMs: 1_000,
        maxResponseBytes: 1_024,
      }
      const authorities = verifierMod.createVerifierAuthorities({ authorities: [authority] })
      const task = {
        scope: { workspace: ws.workspace, preset: 'standard' },
        owner: { principalRecordId: 'owner-1', principalVersion: 1 },
        task: { kind: 'foreground-turn' as const, ref: 'turn-run-1' },
        objective: 'Confirm report output',
      }
      const verifier = new verifierMod.AssistantVerifierService(ctx, {
        databasePath: ws.sqlitePath('verifier-verify'),
        tickIntervalMs: 0,
        authorities: [authority],
        profiles: [
          {
            id: 'fg-report',
            version: 1,
            scope: task.scope,
            owner: task.owner,
            taskKind: 'foreground-turn',
            objective: task.objective,
            validityMs: 60_000,
            bounds: { maxDurationMs: 5_000, maxEvidenceBytes: 4_096 },
            criteria: [
              {
                id: 'result',
                kind: 'document-citations',
                authority: { id: 'sources', digest: authorities[0]!.digest },
                artifactPath: 'report.md',
                requiredText: ['Confirmed result'],
                quotes: [],
              },
            ],
          },
        ],
      })

      const handle = reg!.prepare(task)!
      expect(handle).not.toBeNull()
      await new Promise(resolve => setTimeout(resolve, 2))
      const doneAt = Date.now()
      proof = {
        ...handle,
        dispatchedAt: doneAt - 1,
        completedAt: doneAt,
        status: 'succeeded',
        quiescent: true,
        executionRef: 'turn-run-1',
      }
      await reg!.completed(handle)
      await verifier.tick()

      const inspected = verifier.inspectAcceptedTask(handle.contractId)
      expect(inspected?.state).toBe('done')
      expect(inspected?.receipt?.objectiveStatus).toBe('achieved')
    })

    it('T1-F9-03: HoldoutAuthority with prospective-holdout runs full begin -> next -> record -> finish lifecycle with valid Ed25519 signature', async () => {
      const holdoutMod = await loadWorkspacePackage<{
        HoldoutAuthority: {
          create: (opts: {
            dataset: unknown
            privateKey: unknown
            limits: { maxToolCalls: number; maxOutputBytes: number }
            prospective: unknown
          }) => {
            begin: (binding: unknown) => { sessionId: string; planDigest: string; publicKey: string }
            manifest: () => unknown
            next: () => { cellId: string; armDigest: string; stdin: string } | undefined
            record: (obs: unknown) => void
            finish: () => { complete: boolean; cellVerdicts: unknown[] } & Record<string, unknown>
          }
        }
        verifyHoldoutSignature: (payload: Record<string, unknown>, publicKey: string) => boolean
        verifyProspectiveBenchmarkManifest: (
          manifest: unknown,
          binding: unknown,
          publicKey: string,
          generatorDigest: string,
        ) => boolean
      }>('task-acceptance-contract', './holdout-authority')

      const prospMod = await loadWorkspacePackage<{
        prospectiveGeneratorDigest: (name: string) => string
        generateProspectiveDataset: (name: string) => {
          cases: Array<{ stdin: string; expectedStdout: string; expectedExitCode: number }>
        }
        createProspectiveCertificate: (
          binding: unknown,
          dataset: unknown,
          privateKey: unknown,
          freezeId: string,
        ) => unknown
      }>('task-acceptance-contract', './prospective-holdout')

      const { publicKey, privateKey } = generateKeyPairSync('ed25519')
      const pubPem = publicKey.export({ type: 'spki', format: 'pem' }).toString('utf8')
      const binding = {
        scopeDigest: '1'.repeat(64),
        baselineDigest: '2'.repeat(64),
        candidateDigest: '3'.repeat(64),
        budgetDigest: '4'.repeat(64),
        expiresAt: Date.now() + 60_000,
        repeats: 2,
      }
      const dataset = prospMod.generateProspectiveDataset('order-summary/v2')
      const cert = prospMod.createProspectiveCertificate(binding, dataset, privateKey, randomUUID())
      const authority = holdoutMod.HoldoutAuthority.create({
        dataset,
        privateKey,
        limits: { maxToolCalls: 8, maxOutputBytes: 16_384 },
        prospective: cert,
      })

      const begin = authority.begin(binding)
      const manifest = authority.manifest()
      expect(
        holdoutMod.verifyProspectiveBenchmarkManifest(
          manifest,
          binding,
          pubPem,
          prospMod.prospectiveGeneratorDigest('order-summary/v2'),
        ),
      ).toBe(true)

      const caseByStdin = new Map(dataset.cases.map(c => [c.stdin, c]))
      for (;;) {
        const cell = authority.next()
        if (cell === undefined) break
        const c = caseByStdin.get(cell.stdin)!
        authority.record({
          cellId: cell.cellId,
          armDigest: cell.armDigest,
          stdout: c.expectedStdout,
          exitCode: c.expectedExitCode,
          quiescent: true,
          status: 'completed',
          artifactDigest: '5'.repeat(64),
          toolCalls: [],
        })
      }

      const receipt = authority.finish()
      expect(receipt.complete).toBe(true)
      expect(holdoutMod.verifyHoldoutSignature(receipt, begin.publicKey)).toBe(true)
    })

    it('T1-F9-04: RayStatefulHotplugRuntime executes Stage 1 + Stage 2 + Stage 3 with independentVerify callback', async () => {
      const ws = await tracker.create('t1-f9-04-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const stage = await h.hotplug!.stageAndTrialPlugin({
        slug: 'e2e-good-plugin',
        version: '1.0.0',
        kind: 'tool',
        files: [
          {
            path: 'index.mjs',
            content: [
              'export const inject = ["tools"]',
              'export function apply(ctx) {',
              '  const d = ctx.tools.register({',
              '    name: "e2e_good_tool",',
              '    description: "Good tool",',
              '    parameters: {},',
              '    output: {',
              '      schema: { type: "object", properties: { ok: { type: "boolean" } } },',
              '      render: (_args, value) => [{ type: "text", text: JSON.stringify(value) }],',
              '    },',
              '    execute: async () => ({ ok: true }),',
              '  })',
              '  ctx.effect(() => d)',
              '}',
              '',
            ].join('\n'),
          },
        ],
        independentVerify: (_trialCtx, info) =>
          info.registeredTools.includes('e2e_good_tool') ? { ok: true } : { ok: false, reason: 'missing tool' },
      })
      expect(stage.ok).toBe(true)
      expect(stage.trialFiberDisposed).toBe(true)

      const promote = await h.hotplug!.promotePluginLive({ slug: 'e2e-good-plugin', version: '1.0.0' })
      expect(promote.ok).toBe(true)
      expect(promote.promoted).toBe(true)
      expect(h.hotplug!.confirmObservedPlugin('e2e-good-plugin')).toBe(true)

      const entry = h.hotplug!.listPlugins().find(p => p.slug === 'e2e-good-plugin')
      expect(entry).toMatchObject({ status: 'active', liveMounted: true })
    })

    it('T1-F9-05: AssistantEvolutionService.projectEvaluationOutcome accepts only authoritative Evaluation receipts', async () => {
      const ws = await tracker.create('t1-f9-05-')
      const ctx = new Context()
      contexts.push(ctx)

      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')

      let reg: {
        issueCapability: (claims: Record<string, unknown>) => unknown
        append: (input: Record<string, unknown>) => { id: string }
      } | undefined
      const occurredAt = Date.now()
      const qualityProof = Object.freeze({
        scope: Object.freeze({ workspace: ws.workspace, preset: 'standard' }),
        automationId: 'auto-1',
        runId: 'run-1',
        situation: 'automation:auto-1',
        executionKind: 'agent' as const,
        status: 'succeeded' as const,
        sessionId: 'sess-eval-1',
        occurredAt,
        evidenceRef: Object.freeze({ kind: 'automation-run' as const, ref: 'run-1' }),
      })
      const producerGeneration = `e2e-auto:${crypto.randomUUID()}`
      ctx.provide('assistantAutomations' as never, {
        trustedEvaluationProducerGeneration: () => producerGeneration,
        registerTrustedAutomationEvaluationSink: (r: typeof reg) => {
          reg = r
          return () => {
            if (reg === r) reg = undefined
          }
        },
        resolveQualityEvidence: () => qualityProof,
        validateQualityEvidence: (proof: unknown) => proof === qualityProof,
      } as never)

      await ctx.plugin(policyMod.AssistantPolicyService as never, {
        rayHome: ws.rayHome,
        databasePath: ws.sqlitePath('evo-policy'),
      } as never)
      await ctx.plugin(AssistantEvaluationService as never, {
        databasePath: ws.sqlitePath('evo-eval'),
        projectionIntervalMs: 0,
        reconcileIntervalMs: 0,
      } as never)
      await ctx.plugin(AssistantEvolutionService as never, {
        databasePath: ws.sqlitePath('evo-evolution'),
        reconcileIntervalMs: 0,
      } as never)

      const evalScope = canonicalEvaluationHostScope({ workspace: ws.workspace, preset: 'standard' })
      const evoScope = canonicalEvolutionHostScope({ workspace: ws.workspace, preset: 'standard' })
      const claims = {
        scope: evalScope,
        automationId: 'auto-1',
        situation: 'automation:auto-1',
        runId: 'run-1',
        executionMode: 'production',
        executionStatus: 'succeeded',
        objectiveStatus: 'achieved',
        deliveryStatus: 'not-required',
        metrics: {},
        occurredAt,
        idempotencyKey: `e2e-eval-${randomUUID()}`,
        evaluatorVersion: 'terminal-v1',
      }
      const cap = reg!.issueCapability(claims)
      const stored = reg!.append({
        capabilityReceipt: cap,
        automationId: claims.automationId,
        runId: claims.runId,
        idempotencyKey: claims.idempotencyKey,
      })

      const evo = ctx.get('assistantEvolution' as never) as unknown as {
        projectEvaluationOutcome: (input: {
          scope: { workspace: string; preset: string }
          evaluationId: string
        }) => { id: string; outcome: string }
      }
      expect(() =>
        evo.projectEvaluationOutcome({
          scope: evoScope,
          evaluationId: 'forged-nonexistent-eval-id',
        }),
      ).toThrow(/not found|unavailable|forbidden/i)
      const episode = evo.projectEvaluationOutcome({
        scope: evoScope,
        evaluationId: stored.id,
      })
      expect(episode.outcome).toBe('succeeded')
    })

    it('T1-F9-06: AssistantVerifierService verifyPluginCreation and verifyPluginRevision fail closed gracefully when unconfigured', async () => {
      const ws = await tracker.create('t1-f9-06-')
      const verifierMod = await loadWorkspacePackage<{
        AssistantVerifierService: new (ctx: Context, config: Record<string, unknown>) => {
          verifyPluginCreation: (req: unknown) => Promise<{ status: string; reason?: string }>
          verifyPluginRevision: (req: unknown) => Promise<{ status: string; reason?: string }>
        }
      }>('assistant-verifier')

      const ctx = new Context()
      contexts.push(ctx)
      const verifier = new verifierMod.AssistantVerifierService(ctx, {
        databasePath: ws.sqlitePath('verifier-unconf'),
        tickIntervalMs: 0,
      })

      const createRes = await verifier.verifyPluginCreation({
        jobId: 'job-1',
        slug: 'my-plugin',
      })
      expect(createRes).toMatchObject({ status: 'unknown', reason: 'verification-unavailable' })

      const revRes = await verifier.verifyPluginRevision({
        jobId: 'job-2',
        slug: 'my-plugin',
      })
      expect(revRes).toMatchObject({ status: 'unknown', reason: 'verification-unavailable' })
    })
  })

  // =========================================================================
  // Feature 10: Single Owner Isolation (role === 'owner')
  // =========================================================================
  describe('Feature 10: Single Owner Isolation (role === owner)', () => {
    it('T1-F10-01: Paired role === owner session passes ownsSession, isOwnerSessionAgent, isRayOwnedSession, and isRayEpisodicAuthorized', async () => {
      const ws = await tracker.create('t1-f10-01-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: { ownerRoutes: [] },
        personalMemory: true,
        policy: { rules: ownerRulesForPrincipals(ws.workspace, [owner]) as never },
      })
      harnesses.push(h)

      const { agent, session } = await setupPairedAgent(h, owner, 'owner-session-1')
      expect(h.delivery!.ownsSession(String(session.id))).toBe(true)
      expect(h.delivery!.isOwnerSessionAgent(agent)).toBe(true)
      expect(h.policy!.raySelf!.isRayOwnedSession(agent)).toBe(true)
      expect(h.personalMemory!.isRayEpisodicAuthorized(agent)).toBe(true)
    })

    it('T1-F10-02: Owner session renders ray:self-persona and ray:self-state prompts and invokes ray_read_self / ray_evolve_self', async () => {
      const ws = await tracker.create('t1-f10-02-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const driver = createDeliveryToolDriver()
      const h = await createRayCordisHarness({
        workspace: ws,
        llmStream: driver.llmStream,
        delivery: { ownerRoutes: [] },
        policy: { toolDefaultEffect: 'allow', rules: ownerRulesForPrincipals(ws.workspace, [owner]) as never },
      })
      harnesses.push(h)

      const ch = h.delivery!.issuePairing('test', owner as never)
      h.delivery!.confirmPairing({ challengeId: ch.challenge.id, principal: owner as never, code: ch.code })

      const readRes = await driver.invoke(h, owner, 'chat-owner-session-2', 'ray_read_self', {})
      expect(readRes.isError, readRes.text).toBe(false)

      const evoRes = await driver.invoke(h, owner, 'chat-owner-session-2', 'ray_evolve_self', {
        reason: 'e2e self update',
        selfSummary: 'updated self summary',
      })
      expect(evoRes.isError, evoRes.text).toBe(false)
      expect(h.policy!.raySelf!.snapshot().selfModel.version).toBeGreaterThan(1)

      const boundSid = readActiveBindingSessionId(join(ws.stateDir, 'delivery.sqlite'), 'lark/bot-1/t/owner')
      const sid = SessionId(boundSid)
      const existingAgent = h.ctx.agents.get(sid)
      const resumedHandle = existingAgent === undefined ? await h.ctx.agents.resume({ resumeSessionId: sid }) : undefined
      const activeAgent = existingAgent ?? resumedHandle!.agent
      try {
        const session = activeAgent.session
        expect(session).toBeDefined()
        const { renderPrompt, renderContextSnapshot } = await loadDshSystemPrompt<{
          renderPrompt: (assembled: unknown) => string
          renderContextSnapshot: (assembled: unknown) => string
        }>()
        const assembled = await h.ctx.systemPrompt.assemble({ scope: { id: session.id, session } as never })
        expect(renderPrompt(assembled)).toContain('文鳐')
        expect(renderContextSnapshot(assembled)).toContain('Ray Home')
      } finally {
        await resumedHandle?.dispose()
      }
    })

    it('T1-F10-03: Owner session turn/end captures verbatim user & assistant text into turns.jsonl and episodes.sqlite', async () => {
      const ws = await tracker.create('t1-f10-03-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const driver = createDeliveryToolDriver()
      const h = await createRayCordisHarness({
        workspace: ws,
        llmStream: async function* (options, ctxInfo) {
          if (ctxInfo.callIndex === 1) {
            const reply = 'Reply to Alpha88'
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text: reply }
            yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
            yield { type: 'finish', reason: { kind: 'stop' } }
            return
          }
          yield* driver.llmStream(options, ctxInfo)
        },
        delivery: { ownerRoutes: [] },
        personalMemory: true,
        policy: { toolDefaultEffect: 'allow', rules: ownerRulesForPrincipals(ws.workspace, [owner]) as never },
      })
      harnesses.push(h)

      const ch = h.delivery!.issuePairing('test', owner as never)
      h.delivery!.confirmPairing({ challengeId: ch.challenge.id, principal: owner as never, code: ch.code })
      await h.delivery!.acceptInbound({
        channel: owner.channel,
        account: owner.account,
        eventId: 'ev-alpha88-1',
        occurredAt: Date.now(),
        principal: owner as never,
        conversation: {
          channel: owner.channel,
          account: owner.account,
          tenant: owner.tenant,
          kind: 'dm',
          chat: 'chat-owner-session-3',
        },
        kind: 'text',
        text: 'Owner verbatim turn-Alpha88',
      })
      await h.delivery!.tick()
      await h.delivery!.whenIdle()
      await h.ctx.sessionPersistence.flush()

      const boundSid = readActiveBindingSessionId(join(ws.stateDir, 'delivery.sqlite'), 'lark/bot-1/t/owner')
      const turnsJsonl = await readFile(join(ws.rayHome, 'life-stream', 'turns.jsonl'), 'utf8')
      expect(turnsJsonl).toContain('Owner verbatim turn-Alpha88')

      const db = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
      try {
        const count = (
          db.prepare('SELECT count(*) AS c FROM ray_episode_turns WHERE session_id = ?').get(boundSid) as {
            c: number
          }
        ).c
        expect(count).toBeGreaterThanOrEqual(2)
      } finally {
        db.close()
      }

      const recallRes = await driver.invoke(h, owner, 'chat-owner-session-3', 'episode_recall', { query: 'Alpha88' })
      expect(recallRes.isError, recallRes.text).toBe(false)
      expect(recallRes.text).toContain('Alpha88')
    })

    it('T1-F10-04: ray_owner_veto succeeds for authenticated owner session and reverts evolution', async () => {
      const ws = await tracker.create('t1-f10-04-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const driver = createDeliveryToolDriver()
      const h = await createRayCordisHarness({
        workspace: ws,
        llmStream: driver.llmStream,
        delivery: { ownerRoutes: [] },
        policy: { toolDefaultEffect: 'allow', rules: ownerRulesForPrincipals(ws.workspace, [owner]) as never },
      })
      harnesses.push(h)

      const ch = h.delivery!.issuePairing('test', owner as never)
      h.delivery!.confirmPairing({ challengeId: ch.challenge.id, principal: owner as never, code: ch.code })
      const evoRes = await driver.invoke(h, owner, 'chat-owner-session-4', 'ray_evolve_self', {
        reason: 'rename test',
        name: '暂名',
      })
      expect(evoRes.isError, evoRes.text).toBe(false)
      expect(h.policy!.raySelf!.snapshot().selfModel.name).toBe('暂名')

      const vetoRes = await driver.invoke(h, owner, 'chat-owner-session-4', 'ray_owner_veto', {
        reason: 'keep original name',
      })
      expect(vetoRes.isError, vetoRes.text).toBe(false)
      expect(h.policy!.raySelf!.snapshot().selfModel.name).toBe('文鳐')
      const bio = await readFile(join(ws.rayHome, 'self', 'autobiography.jsonl'), 'utf8')
      expect(bio).toContain('owner-veto')
    })

    it('T1-F10-05: Owner-linked alias session (role === linked) is distinct from owner on isOwnerSessionAgent', async () => {
      const ws = await tracker.create('t1-f10-05-')
      const owner = { channel: 'lark', account: 'bot-1', tenant: 't', user: 'owner' }
      const linked = { channel: 'telegram', account: 'tg-1', tenant: 't', user: 'linked-user' }
      const h = await createRayCordisHarness({
        workspace: ws,
        delivery: { ownerRoutes: [] },
        policy: { rules: ownerRulesForPrincipals(ws.workspace, [owner, linked]) as never },
      })
      harnesses.push(h)

      const ownerSide = await setupPairedAgent(h, owner, 'owner-session-5')
      const linkedSide = await setupPairedAgent(h, linked, 'linked-session-5')
      expect(linkedSide.confirmed.role).toBe('linked')
      expect(h.delivery!.isOwnerSessionAgent(ownerSide.agent)).toBe(true)
      expect(h.delivery!.isOwnerSessionAgent(linkedSide.agent)).toBe(false)
    })

    it('T1-F10-06: RayHomeRuntime setSessionRole/getSessionRole tracks front-consciousness, worker, and reflection for owner sessions', async () => {
      const ws = await tracker.create('t1-f10-06-')
      const h = await createRayCordisHarness({ workspace: ws })
      harnesses.push(h)

      expect(h.policy!.raySelf!.getSessionRole('unset-session')).toBe('front-consciousness')
      h.policy!.raySelf!.setSessionRole('owner-worker-1', 'worker')
      h.policy!.raySelf!.setSessionRole('owner-refl-1', 'reflection')
      expect(h.policy!.raySelf!.getSessionRole('owner-worker-1')).toBe('worker')
      expect(h.policy!.raySelf!.getSessionRole('owner-refl-1')).toBe('reflection')
      expect(existsSync(join(ws.rayHome, 'self', 'self-model.json'))).toBe(true)
    })
  })
})
