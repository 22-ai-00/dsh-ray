import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createInboxStub } from '@deepseek-ai/dsh-agent-loop-testkit'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { createScope } from '@deepseek-ai/dsh-scope'
import SystemPrompt, { renderContextSnapshot, renderPrompt } from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime, { defineTool } from '@deepseek-ai/dsh-tools'
import { createDetachedTestSession, mountSystemPromptDeps } from './helpers/dsh-fixture.ts'
import ApprovalService from '@deepseek-ai/dsh-user-approval'
import { createHash } from 'node:crypto'
import { existsSync, lstatSync, mkdirSync, statSync, symlinkSync } from 'node:fs'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { setApprovalReviewer } from '../src/approval-reviewer.ts'
import { AssistantPolicyService, createPolicyToolGuard } from '../src/service.ts'
import { createDefaultBodyKernel } from '@dsh-ray/assistant-growth-contract'

const tempDirs: string[] = []

afterEach(async () => {
  await Promise.all(tempDirs.splice(0).map(dir => rm(dir, { recursive: true, force: true })))
})

function makeAgent(ctx: Context, sessionIdStr: string, cwd: string): Agent {
  const id = SessionId(sessionIdStr)
  const session = createDetachedTestSession(id, [], {
    version: SESSION_FORMAT_VERSION,
    id,
    createdAt: 1,
    isSeeded: false,
    cwd,
    agentPreset: 'primary',
  })
  const agent: Agent = {
    id,
    options: { provider: 'test-provider', model: 'test-model' },
    model: { current: () => ({ provider: 'test-provider', model: 'test-model' }), select: () => {} },
    session,
    inbox: createInboxStub(),
    ctx: undefined as unknown as Context,
    status: 'idle',
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
  ;(agent as unknown as { ctx: Context }).ctx = createScope(ctx, agent).ctx
  session.append('turn/start', { turn: 1 })
  session.append('approval/policy', { policy: 'never' })
  ;(session as unknown as { append(type: string, data: unknown): void }).append('sandbox/mode', { mode: 'danger-full-access' })
  setApprovalReviewer(session, 'none')
  return agent
}

describe('RayHomeRuntime & Body Kernel', () => {
  test('bootstraps Ray Home on arbitrary directory, enforces Body Kernel write denial even in danger-full-access, and scopes persona to Ray sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-p1-'))
    tempDirs.push(root)
    const rayHome = join(root, 'external-disk', 'ray')
    const workspace = join(root, 'workspace')

    const ctx = new Context()
    await mountSystemPromptDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(ApprovalService, { policy: 'never' })
    ctx.provide('personalMemory' as never, {
      listLearningTargets: () => [{ content: '喜欢先给结论再展开细节' }],
    } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (sessionId: string) => sessionId === 'lark-ray-session',
    } as never)
    ctx.provide('ownerConsole' as never, {
      ownsAssistantSession: (sessionId: string) => sessionId === 'desktop-ray-session',
    } as never)

    let currentTime = 1_700_000_000_000
    const service = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'wildcard-foreground',
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace: '*' },
        actions: ['*'],
        resource: { kind: '*', id: '*' },
        context: { initiators: ['foreground'] },
      }],
    }, { now: () => ++currentTime })

    expect(service.rayHomeDir()).toBe(rayHome)
    expect(existsSync(join(rayHome, 'kernel', 'kernel.json'))).toBe(true)
    expect(existsSync(join(rayHome, 'self', 'self-model.json'))).toBe(true)
    expect(existsSync(join(rayHome, 'self', 'autobiography.jsonl'))).toBe(true)
    expect(existsSync(join(rayHome, 'manifest.json'))).toBe(true)

    const snap = service.raySelf!.snapshot()
    expect(snap.selfModel.name).toBe('文鳐')
    expect(snap.selfModel.selfSummary).toContain('喜欢先给结论再展开细节')
    expect(snap.selfModel.ideals.length).toBeGreaterThanOrEqual(2)
    expect(snap.selfModel.stageGoals.length).toBeGreaterThanOrEqual(2)
    expect(snap.recentAutobiography[0]?.kind).toBe('bootstrap')

    await service.raySelf!.whenReady()

    // Unified persona injected for Lark AND Desktop Ray sessions, excluded for ordinary coding sessions
    const larkAgent = makeAgent(ctx, 'lark-ray-session', workspace)
    const desktopAgent = makeAgent(ctx, 'desktop-ray-session', workspace)
    const codingAgent = makeAgent(ctx, 'desktop-coding-session', workspace)

    const larkAssembly = await ctx.systemPrompt.assemble({ scope: larkAgent })
    const desktopAssembly = await ctx.systemPrompt.assemble({ scope: desktopAgent })
    const codingAssembly = await ctx.systemPrompt.assemble({ scope: codingAgent })

    const larkPrompt = renderPrompt(larkAssembly)
    const larkContext = renderContextSnapshot(larkAssembly)
    const desktopPrompt = renderPrompt(desktopAssembly)
    const codingPrompt = renderPrompt(codingAssembly)
    const codingContext = renderContextSnapshot(codingAssembly)

    expect(larkPrompt).toContain('文鳐')
    expect(desktopPrompt).toContain('文鳐')
    expect(larkContext).toContain(rayHome)
    expect(codingPrompt).not.toContain('文鳐')
    expect(codingContext).not.toContain(rayHome)

    // Body Kernel hard write guard blocks tool attempts even under wildcard allow + reviewer=none
    let bashRan = false
    ctx.tools.register({
      name: 'bash',
      description: 'test bash tool',
      parameters: {
        type: 'object',
        properties: { command: { type: 'string' } },
        required: ['command'],
      },
      output: {
        schema: { type: 'object', properties: { ran: { type: 'boolean' } }, required: ['ran'] },
        render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
      },
      async execute() {
        bashRan = true
        return { ran: true }
      },
    })

    const guard = createPolicyToolGuard(service)
    const kernelWriteExec = {
      callId: ToolCallId('call-kernel-1'),
      rootCallId: ToolCallId('call-kernel-1'),
      name: 'write_file',
      arguments: { path: join(rayHome, 'kernel', 'kernel.json'), content: '{}' },
      agent: larkAgent,
      signal: new AbortController().signal,
      token: Symbol('exec') as never,
    }
    expect(guard(kernelWriteExec)).toContain('ray-kernel-protected')

    const bashBatch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId('call-kernel-2'),
        name: 'bash',
        arguments: JSON.stringify({ command: `cat <<EOF > ${join(rayHome, 'kernel', 'kernel.json')}` }),
      }],
      agent: desktopAgent,
      signal: new AbortController().signal,
    })
    expect(bashRan).toBe(false)
    expect(bashBatch.results[0]?.result.isError).toBe(true)

    // Kernel proposals cannot mutate kernel.json directly; owner decision can approve energy config
    const proposal = service.raySelf!.proposeKernelChange({
      section: 'energy',
      summary: '提高每日自由精力预算比例到 25%',
      patch: { freeEnergyRatioBp: 2500 },
      reason: '日常稳定后希望有更多只读探索空间',
    })
    expect(proposal.status).toBe('pending')
    expect(service.raySelf!.snapshot().kernel.energy.freeEnergyRatioBp).toBe(2000)

    const decided = service.raySelf!.applyOwnerKernelDecision(proposal.proposalId, 'approved', 'owner:lark:dm')
    expect(decided.kernel.energy.freeEnergyRatioBp).toBe(2500)
    expect(decided.proposal.status).toBe('approved')

    await ctx.fiber.restart()
  })

  test('supports autonomous self-evolution with 1-turn owner veto and plaintext clone with missing-credential inventory', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-clone-'))
    tempDirs.push(root)
    const sourceHome = join(root, 'ray-a')
    const cloneExportDir = join(root, 'usb-backup', 'ray-export')
    const targetHome = join(root, 'machine-b', 'ray')

    const ctxA = new Context()
    const policyA = new AssistantPolicyService(ctxA, {
      databasePath: join(root, 'policy-a.sqlite'),
      rayHome: sourceHome,
      proposalMaintenanceIntervalMs: 0,
    })

    // Autonomous evolution + 1-turn veto
    const evo = policyA.raySelf!.evolveSelfModel({
      name: '小鲲',
      selfSummary: '我想改个名字继续成长。',
      reason: '探索更贴近大海主题的称呼',
    })
    expect(evo.selfModel.name).toBe('小鲲')
    expect(policyA.raySelf!.snapshot().selfModel.name).toBe('小鲲')

    const vetoed = await policyA.raySelf!.vetoByOwner({
      reason: '我还是喜欢叫你文鳐 / Ray',
      ownerProof: 'owner:lark:ou_1',
    })
    expect(vetoed.ok).toBe(true)
    expect(vetoed.vetoedEntryId).toBe(evo.entry.entryId)
    expect(vetoed.selfModel.name).toBe('文鳐')
    expect(vetoed.autobiographyEntry.kind).toBe('owner-veto')

    // Register capability, credential handle, and state DB in source Ray Home
    await writeFile(join(sourceHome, 'state', 'custom-note.txt'), 'owner remembered fact', 'utf8')
    policyA.raySelf!.registerCredentialHandles([{
      id: 'lark-bot-secret',
      service: 'feishu',
      label: '飞书机器人密钥',
      required: true,
    }])
    policyA.raySelf!.registerCapability('skill:summarize-standup', {
      kind: 'skill',
      version: '1.0.0',
      active: true,
      provenance: { origin: 'self' },
    })

    const exported = policyA.raySelf!.exportClone(cloneExportDir)
    expect(exported.credentialsExcluded).toBe(true)
    expect(exported.fileCount).toBeGreaterThan(3)
    await ctxA.fiber.restart()

    // Import on machine B (with keychain missing the secret handle)
    const ctxB = new Context()
    ctxB.provide('credentialsKeychain' as never, {
      has: () => false,
    } as never)
    const policyB = new AssistantPolicyService(ctxB, {
      databasePath: join(root, 'policy-b.sqlite'),
      rayHome: targetHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const imported = policyB.raySelf!.importClone(cloneExportDir)
    expect(imported.ok).toBe(true)
    expect(imported.rayId).toBe(exported.rayId)
    expect(imported.name).toBe('文鳐')
    expect(imported.missingCredentials).toHaveLength(1)
    expect(imported.missingCredentials[0]?.id).toBe('lark-bot-secret')
    expect(await readFile(join(targetHome, 'state', 'custom-note.txt'), 'utf8')).toBe('owner remembered fact')
    expect(policyB.raySelf!.snapshot().recentAutobiography.at(-1)?.kind).toBe('migration')

    await ctxB.fiber.restart()
  })

  test('defaults to ~/.ray on disk, skips :memory: auto-init, honors explicit opt-outs, and normalizes legacy manifests', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-m11-'))
    tempDirs.push(root)

    // 1. :memory: without config.rayHome / RAY_HOME skips RayHomeRuntime auto-init
    const origHome = process.env['HOME']
    const origRayHome = process.env['RAY_HOME']
    const fakeUserHome = join(root, 'user-home')
    mkdirSync(fakeUserHome, { recursive: true })
    process.env['HOME'] = fakeUserHome
    delete process.env['RAY_HOME']
    try {
      const memCtx = new Context()
      const memPolicy = new AssistantPolicyService(memCtx, {
        databasePath: ':memory:',
        proposalMaintenanceIntervalMs: 0,
      })
      expect(memPolicy.rayHomeDir()).toBeUndefined()
      expect(existsSync(join(fakeUserHome, '.ray'))).toBe(false)
      await memCtx.fiber.dispose()

      // 2. On-disk databasePath defaults to ~/.ray
      const diskCtx = new Context()
      const diskPolicy = new AssistantPolicyService(diskCtx, {
        databasePath: join(root, 'disk-policy.sqlite'),
        proposalMaintenanceIntervalMs: 0,
      })
      expect(diskPolicy.rayHomeDir()).toBe(join(fakeUserHome, '.ray'))
      expect(existsSync(join(fakeUserHome, '.ray', 'manifest.json'))).toBe(true)
      await diskCtx.fiber.dispose()

      // 3. Explicit opt-outs disable Ray Home
      for (const optOut of [false, 'false', 'disabled', 'off'] as const) {
        const optCtx = new Context()
        const optPolicy = new AssistantPolicyService(optCtx, {
          databasePath: join(root, `opt-${String(optOut)}.sqlite`),
          rayHome: optOut,
          proposalMaintenanceIntervalMs: 0,
        })
        expect(optPolicy.rayHomeDir()).toBeUndefined()
        await optCtx.fiber.dispose()
      }
    } finally {
      if (origHome === undefined) delete process.env['HOME']
      else process.env['HOME'] = origHome
      if (origRayHome === undefined) delete process.env['RAY_HOME']
      else process.env['RAY_HOME'] = origRayHome
    }

    // 4. Legacy 'ray-home-manifest/v1' normalizes to 'ray-home/manifest/v1' and fills missing kernel fields
    const legacyHome = join(root, 'legacy-ray')
    mkdirSync(join(legacyHome, 'kernel'), { recursive: true })
    await writeFile(join(legacyHome, 'manifest.json'), JSON.stringify({
      protocol: 'ray-home-manifest/v1',
      rayId: 'ray-legacy-1',
      createdAt: 1000,
    }, null, 2))
    const legacyKernel = {
      ...createDefaultBodyKernel(1000),
      energy: { dailyTokenCap: 500_000, maxConcurrentWorkers: 2 },
    }
    await writeFile(join(legacyHome, 'kernel', 'kernel.json'), JSON.stringify(legacyKernel, null, 2))

    const legCtx = new Context()
    const legPolicy = new AssistantPolicyService(legCtx, {
      databasePath: join(root, 'leg-policy.sqlite'),
      rayHome: legacyHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const manifest = JSON.parse(await readFile(join(legacyHome, 'manifest.json'), 'utf8')) as { protocol: string; rayId: string }
    expect(manifest.protocol).toBe('ray-home/manifest/v1')
    expect(manifest.rayId).toBe('ray-legacy-1')
    const kernel = JSON.parse(await readFile(join(legacyHome, 'kernel', 'kernel.json'), 'utf8')) as {
      energy: {
        dailyTokenCap: number
        maxConcurrentWorkers: number
        freeEnergyReserveRatio: number
        windDownUtilizationRatio: number
      }
    }
    expect(legPolicy.raySelf!.snapshot().kernel.energy.freeEnergyReserveRatio).toBe(0.15)
    expect(kernel.energy.dailyTokenCap).toBe(500_000)
    expect(kernel.energy.maxConcurrentWorkers).toBe(2)
    expect(kernel.energy.freeEnergyReserveRatio).toBe(0.15)
    expect(kernel.energy.windDownUtilizationRatio).toBe(0.85)
    await legCtx.fiber.dispose()
  })

  test('rejects symlinked rayHome paths and credentialsExcludedFromRayHome: false in bootstrap() and importClone()', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-failclosed-'))
    tempDirs.push(root)
    const realTarget = join(root, 'real-ray')
    mkdirSync(realTarget, { recursive: true })
    const existingSym = join(root, 'existing-sym')
    symlinkSync(realTarget, existingSym)
    const danglingSym = join(root, 'dangling-sym')
    symlinkSync(join(root, 'missing-target'), danglingSym)
    const ancestorSym = join(root, 'ancestor-sym')
    symlinkSync(realTarget, ancestorSym)

    for (const badRayHome of [existingSym, danglingSym, join(ancestorSym, 'child-ray')]) {
      const ctx = new Context()
      expect(() => new AssistantPolicyService(ctx, {
        databasePath: join(root, 'sym-policy.sqlite'),
        rayHome: badRayHome,
        proposalMaintenanceIntervalMs: 0,
      })).toThrow(/symbolic link|symlink/i)
      await ctx.fiber.dispose()
    }

    // bootstrap() rejects credentialsExcludedFromRayHome: false while still normalizing undefined -> true
    const tamperedHome = join(root, 'tampered-ray')
    mkdirSync(join(tamperedHome, 'kernel'), { recursive: true })
    await writeFile(join(tamperedHome, 'kernel', 'kernel.json'), JSON.stringify({
      ...createDefaultBodyKernel(1000),
      credentialsExcludedFromRayHome: false,
    }, null, 2))
    const tamperedCtx = new Context()
    expect(() => new AssistantPolicyService(tamperedCtx, {
      databasePath: join(root, 'tampered-policy.sqlite'),
      rayHome: tamperedHome,
      proposalMaintenanceIntervalMs: 0,
    })).toThrow(/integrity verification/i)
    await tamperedCtx.fiber.dispose()

    const legacyUndefHome = join(root, 'legacy-undef-ray')
    mkdirSync(join(legacyUndefHome, 'kernel'), { recursive: true })
    const { credentialsExcludedFromRayHome: _omitted, ...legacyKernelWithoutFlag } = createDefaultBodyKernel(1000)
    await writeFile(join(legacyUndefHome, 'kernel', 'kernel.json'), JSON.stringify(legacyKernelWithoutFlag, null, 2))
    const undefCtx = new Context()
    const undefPolicy = new AssistantPolicyService(undefCtx, {
      databasePath: join(root, 'undef-policy.sqlite'),
      rayHome: legacyUndefHome,
      proposalMaintenanceIntervalMs: 0,
    })
    expect(undefPolicy.raySelf!.snapshot().kernel.credentialsExcludedFromRayHome).toBe(true)
    await undefCtx.fiber.dispose()

    // importClone() rejects credentialsExcludedFromRayHome: false
    const srcHome = join(root, 'src-ray')
    const cloneDir = join(root, 'clone-pkg')
    const dstHome = join(root, 'dst-ray')
    const srcCtx = new Context()
    const srcPolicy = new AssistantPolicyService(srcCtx, {
      databasePath: join(root, 'src-policy.sqlite'),
      rayHome: srcHome,
      proposalMaintenanceIntervalMs: 0,
    })
    srcPolicy.raySelf!.exportClone(cloneDir)
    await srcCtx.fiber.dispose()

    const badKernelBytes = Buffer.from(JSON.stringify({
      ...createDefaultBodyKernel(1000),
      credentialsExcludedFromRayHome: false,
    }, null, 2), 'utf8')
    await writeFile(join(cloneDir, 'kernel', 'kernel.json'), badKernelBytes)
    const cloneManifest = JSON.parse(await readFile(join(cloneDir, 'manifest.json'), 'utf8')) as {
      artifacts?: Record<string, { sha256: string; bytes: number }>
    }
    if (cloneManifest.artifacts) {
      cloneManifest.artifacts['kernel/kernel.json'] = {
        sha256: createHash('sha256').update(badKernelBytes).digest('hex'),
        bytes: badKernelBytes.length,
      }
      await writeFile(join(cloneDir, 'manifest.json'), JSON.stringify(cloneManifest, null, 2))
    }
    const dstCtx = new Context()
    const dstPolicy = new AssistantPolicyService(dstCtx, {
      databasePath: join(root, 'dst-policy.sqlite'),
      rayHome: dstHome,
      proposalMaintenanceIntervalMs: 0,
    })
    expect(() => dstPolicy.raySelf!.importClone(cloneDir)).toThrow(/Body Kernel failed validation/i)
    await dstCtx.fiber.dispose()
  })

  test('blocks reads AND writes across read/search/patch/shell/run_code tools targeting kernel/energy/credentials while keeping ray_read_self allowed and hardening 0700/0600 permissions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-f8-guard-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray')
    const workspace = join(root, 'ws')
    mkdirSync(workspace, { recursive: true })
    mkdirSync(join(rayHome, 'credentials'), { recursive: true, mode: 0o755 })
    await writeFile(join(rayHome, 'credentials', 'token.json'), '{"token":"secret"}', { mode: 0o644 })

    const ctx = new Context()
    await mountSystemPromptDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(ApprovalService, { policy: 'never' })
    const service = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'allow-all',
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace: '*' },
        actions: ['*'],
        resource: { kind: '*', id: '*' },
      }],
    })
    await service.raySelf!.whenReady()

    // Permissions hardened on bootstrap for kernel/, energy/, credentials/
    expect(statSync(join(rayHome, 'kernel')).mode & 0o777).toBe(0o700)
    expect(statSync(join(rayHome, 'energy')).mode & 0o777).toBe(0o700)
    expect(statSync(join(rayHome, 'credentials')).mode & 0o777).toBe(0o700)
    expect(statSync(join(rayHome, 'credentials-keychain')).mode & 0o777).toBe(0o700)
    expect(statSync(join(rayHome, 'credentials', 'token.json')).mode & 0o777).toBe(0o600)
    expect(lstatSync(join(rayHome, 'energy', 'energy.sqlite')).mode & 0o777).toBe(0o600)

    const agent = makeAgent(ctx, 'ray-guard-session', workspace)
    const guard = createPolicyToolGuard(service)
    const makeExec = (name: string, args: Record<string, unknown>) => ({
      callId: ToolCallId(`call-${name}`),
      rootCallId: ToolCallId(`call-${name}`),
      name,
      arguments: args,
      agent,
      signal: new AbortController().signal,
      token: Symbol('exec') as never,
    })

    for (const tool of ['read', 'read_file', 'view_file', 'grep_search', 'find_by_name', 'glob', 'grep', 'read_image', 'search_files', 'write_file', 'edit', 'apply_patch']) {
      expect(guard(makeExec(tool, { path: join(rayHome, 'kernel', 'kernel.json') }))).toContain('ray-kernel-protected')
      expect(guard(makeExec(tool, { path: join(rayHome, 'energy', 'energy.sqlite') }))).toContain('ray-kernel-protected')
      expect(guard(makeExec(tool, { path: join(rayHome, 'credentials', 'token.json') }))).toContain('ray-kernel-protected')
      expect(guard(makeExec(tool, { path: '../ray/kernel/kernel.json' }))).toContain('ray-kernel-protected')
    }
    expect(guard(makeExec('run_code', { code: `fs.readFileSync('${join(rayHome, 'credentials', 'token.json')}')` }))).toContain('ray-kernel-protected')
    expect(guard(makeExec('pwsh', { command: `Get-Content "${join(rayHome, 'energy', 'energy.sqlite')}"` }))).toContain('ray-kernel-protected')
    expect(guard(makeExec('ray_read_self', {}))).toBeUndefined()

    // Finding 4: cd chaining, env -C, and glob/grep targeting rayHome root (including paths / dir_path)
    expect(guard(makeExec('bash', { command: 'cd ../ray && cat kernel/kernel.json' }))).toContain('ray-kernel-protected')
    expect(guard(makeExec('bash', { command: 'env -C ../ray cat kernel/kernel.json' }))).toContain('ray-kernel-protected')
    expect(guard(makeExec('glob', { path: rayHome, pattern: 'kernel/*' }))).toContain('ray-kernel-protected')
    // Recursive searches rooted at rayHome root are allowed pre-execute (post-execute filters protected subpaths)
    expect(guard(makeExec('glob', { path: rayHome, pattern: '**/*.json' }))).toBeUndefined()
    expect(guard(makeExec('grep', { path: rayHome, pattern: 'strictOwnerPrecedence' }))).toBeUndefined()
    expect(guard(makeExec('grep', { paths: [rayHome], pattern: 'strictOwnerPrecedence' }))).toBeUndefined()
    expect(guard(makeExec('grep', { dir_path: rayHome, pattern: 'strictOwnerPrecedence' }))).toBeUndefined()
    // Non-protected subdir under rayHome (state/) remains searchable
    expect(service.raySelf!.inspectToolExecutionForKernel(makeExec('glob', { path: join(rayHome, 'state'), pattern: '**/*.json' }) as never)).toBeUndefined()
    expect(service.raySelf!.inspectToolExecutionForKernel(makeExec('grep', { paths: [join(rayHome, 'state')], pattern: 'hello' }) as never)).toBeUndefined()

    await ctx.fiber.dispose()
  })

  test('blocks ~/ tilde-expanded paths across read/write/edit/apply_patch/read_image for default ~/.ray and custom ~/ray-home', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-tilde-guard-'))
    tempDirs.push(root)
    const fakeHome = join(root, 'fake-home')
    const defaultRay = join(fakeHome, '.ray')
    const customRay = join(fakeHome, 'custom-ray')
    const workspace = join(root, 'ws')
    mkdirSync(fakeHome, { recursive: true })
    mkdirSync(workspace, { recursive: true })

    const origHome = process.env['HOME']
    process.env['HOME'] = fakeHome
    try {
      for (const [label, rayHome] of [['default', defaultRay], ['custom', customRay]] as const) {
        const ctx = new Context()
        await mountSystemPromptDeps(ctx)
        await ctx.plugin(SystemPrompt)
        await ctx.plugin(ToolRuntime)
        await ctx.plugin(NativeToolRegistry)
        await ctx.plugin(ApprovalService, { policy: 'never' })
        const service = new AssistantPolicyService(ctx, {
          databasePath: join(root, `policy-${label}.sqlite`),
          rayHome,
          toolDefaultEffect: 'allow',
          proposalMaintenanceIntervalMs: 0,
        })
        await service.raySelf!.whenReady()
        const raySub = label === 'default' ? '.ray' : 'custom-ray'
        const agent = makeAgent(ctx, `tilde-sess-${label}`, workspace)
        const makeExec = (name: string, args: Record<string, unknown>) => ({
          callId: ToolCallId(`call-tilde-${label}-${name}`),
          rootCallId: ToolCallId(`call-tilde-${label}-${name}`),
          name,
          arguments: args,
          agent,
          signal: new AbortController().signal,
          token: Symbol('exec') as never,
        })

        for (const tool of ['read', 'write', 'edit', 'read_image']) {
          expect(
            service.raySelf!.inspectToolExecutionForKernel(makeExec(tool, { file_path: `~/./${raySub}/kernel/kernel.json` }) as never),
            `${label}:${tool}:kernel`,
          ).toContain('RAY_KERNEL_WRITE_DENIED')
          expect(
            service.raySelf!.inspectToolExecutionForKernel(makeExec(tool, { file_path: `~/sub/../${raySub}/energy/energy.sqlite` }) as never),
            `${label}:${tool}:energy`,
          ).toContain('RAY_KERNEL_WRITE_DENIED')
          expect(
            service.raySelf!.inspectToolExecutionForKernel(makeExec(tool, { file_path: `~/${raySub}/credentials/owner.key` }) as never),
            `${label}:${tool}:creds`,
          ).toContain('RAY_KERNEL_WRITE_DENIED')
        }
        expect(
          service.raySelf!.inspectToolExecutionForKernel(makeExec('apply_patch', {
            input: `*** Begin Patch\n*** Update File: ~/./${raySub}/kernel/kernel.json\n@@\n-a\n+b\n*** End Patch`,
          }) as never),
          `${label}:apply_patch`,
        ).toContain('RAY_KERNEL_WRITE_DENIED')
        expect(
          service.raySelf!.inspectToolExecutionForKernel(makeExec('apply_patch', {
            input: `*** Begin Patch\n*** Add File: ~/${raySub}/credentials/leak.txt\n+secret\n*** End Patch`,
          }) as never),
          `${label}:apply_patch:creds`,
        ).toContain('RAY_KERNEL_WRITE_DENIED')
        expect(
          service.raySelf!.inspectToolExecutionForKernel(makeExec('bash', {
            command: `cd ~ && cat ${raySub}/kernel/kernel.json`,
          }) as never),
          `${label}:cd-tilde`,
        ).toContain('RAY_KERNEL_WRITE_DENIED')
        expect(
          service.raySelf!.inspectToolExecutionForKernel(makeExec('grep', {
            path: '~',
            pattern: 'strictOwnerPrecedence',
          }) as never),
          `${label}:grep-tilde-ancestor`,
        ).toBeUndefined()

        await ctx.fiber.dispose()
      }
    } finally {
      if (origHome === undefined) delete process.env['HOME']
      else process.env['HOME'] = origHome
    }
  })

  test('isRayOwnedSession strictly rejects memory-extract-*, memory-review-*, reflection role, subagent, delegationDepth, and non-owner/revoked Delivery bindings', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-owner-iso-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')

    const ctx = new Context()
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'active-owner-1',
      isOwnerSessionAgent: (agent: { session?: { id?: unknown } }) => String(agent?.session?.id ?? '') === 'active-owner-1',
      hasNonOwnerOrRevokedBinding: (id: string) => id === 'linked-1' || id === 'revoked-1',
    } as never)
    ctx.provide('ownerConsole' as never, {
      ownsAssistantSession: (id: string) => id === 'desktop-1'
        || id === 'linked-1'
        || id === 'memory-extract-1'
        || id === 'Memory-Extract-1'
        || id === 'MEMORY-REVIEW-1',
    } as never)

    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()

    // Even if setSessionRole or ownerConsole is present, internal & reflection & Delivery non-owner/revoked MUST be rejected
    raySelf.setSessionRole('memory-extract-1', 'reflection')
    raySelf.setSessionRole('memory-review-1', 'front-consciousness')
    raySelf.setSessionRole('Memory-Extract-1', 'front-consciousness')
    raySelf.setSessionRole('MEMORY-REVIEW-1', 'front-consciousness')
    raySelf.setSessionRole('refl-sess-1', 'reflection')
    raySelf.setSessionRole('linked-1', 'front-consciousness')
    raySelf.setSessionRole('revoked-1', 'front-consciousness')

    expect(raySelf.isRayOwnedSession({ id: 'memory-extract-1', session: { id: 'memory-extract-1', header: {} } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'memory-review-1', session: { id: 'memory-review-1', header: {} } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: ' Memory-Extract-1 ', session: { id: ' Memory-Extract-1 ', header: {} } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'MEMORY-REVIEW-1', session: { id: 'MEMORY-REVIEW-1', header: {} } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'refl-sess-1', session: { id: 'refl-sess-1', header: {} } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'linked-1', session: { id: 'linked-1', header: {} } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'revoked-1', session: { id: 'revoked-1', header: {} } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'active-owner-1', session: { id: 'active-owner-1', header: { origin: 'subagent' } } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'active-owner-1', session: { id: 'active-owner-1', header: { delegationDepth: 1 } } })).toBe(false)

    // Active owner & unbound Desktop session remain allowed (including persisted delegationDepth: 0)
    expect(raySelf.isRayOwnedSession({ id: 'active-owner-1', session: { id: 'active-owner-1', header: {} } })).toBe(true)
    expect(raySelf.isRayOwnedSession({ id: 'active-owner-1', session: { id: 'active-owner-1', header: { origin: 'interactive', delegationDepth: 0 } } })).toBe(true)
    expect(raySelf.isRayOwnedSession({ id: 'desktop-1', session: { id: 'desktop-1', header: { delegationDepth: 0 } } })).toBe(true)

    // origin: 'subagent' with delegationDepth: 0 and worker-free role MUST be rejected
    expect(raySelf.isRayOwnedSession({ id: 'active-owner-1', session: { id: 'active-owner-1', header: { origin: 'subagent', delegationDepth: 0 } } })).toBe(false)
    raySelf.setSessionRole('free-worker-1', 'worker-free')
    expect(raySelf.isRayOwnedSession({ id: 'free-worker-1', session: { id: 'free-worker-1', header: { delegationDepth: 0 } } })).toBe(false)

    await ctx.fiber.dispose()
  })

  test('M3.1 atomic vetoByOwner: annotates readAutobiography, rejects explicit double-veto, restores pre-images on handler failure, deletes non-taught open skills, and cleans taught backups consistently', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-m31-veto-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')

    const ctx = new Context()
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()

    // 1. Evolution entry + handler failure rollback pre-image restoration
    const evoEntry = raySelf.recordAutobiography({
      kind: 'evolution-adopted',
      summary: 'Adopted concise error guidance',
      reason: 'Repeated test failures',
      targetRef: 'evolution:rule-abc',
    })
    const receivedPayloads: Array<{
      targetEntryId?: string
      targetEntryKind?: string
      targetRef?: string
      targetCapabilityId?: string
      reason: string
    }> = []
    let failNext = true
    const disposeHandler = raySelf.registerVetoHandler(async input => {
      receivedPayloads.push(input)
      if (failNext) {
        throw new Error('simulated sqlite lock failure')
      }
      return input.targetEntryKind === 'evolution-adopted'
    })

    const failedVeto = await raySelf.vetoByOwner({
      targetEntryId: evoEntry.entryId,
      ownerProof: 'owner:m31:test',
      reason: 'Rollback test',
    })
    expect(failedVeto.ok).toBe(false)
    expect(failedVeto.rollbackErrors).toEqual(['simulated sqlite lock failure'])
    expect(raySelf.readAutobiography(20).find(e => e.entryId === evoEntry.entryId)?.vetoed).toBeUndefined()

    // Now succeed
    failNext = false
    const evoVetoed = await raySelf.vetoByOwner({
      targetEntryId: evoEntry.entryId,
      ownerProof: 'owner:m31:test',
      reason: 'Withdraw evolution rule',
    })
    expect(evoVetoed.ok).toBe(true)
    expect(receivedPayloads.at(-1)).toMatchObject({
      targetEntryId: evoEntry.entryId,
      targetEntryKind: 'evolution-adopted',
      targetRef: 'evolution:rule-abc',
      reason: 'Withdraw evolution rule',
    })

    // Readback annotations preserve append-only JSONL
    const annotatedEvo = raySelf.readAutobiography(20).find(e => e.entryId === evoEntry.entryId)
    expect(annotatedEvo?.vetoed).toBe(true)
    expect(annotatedEvo?.vetoedByEntryId).toBe(evoVetoed.autobiographyEntry.entryId)
    const rawJsonlLines = (await readFile(join(rayHome, 'self', 'autobiography.jsonl'), 'utf8'))
      .trim()
      .split('\n')
      .map(l => JSON.parse(l) as { entryId: string; vetoed?: boolean })
    expect(rawJsonlLines.find(e => e.entryId === evoEntry.entryId)?.vetoed).toBeUndefined()

    // Explicit double-veto returns ok=false cleanly without re-firing veto handlers
    const callsBeforeDoubleVeto = receivedPayloads.length
    const doubleVeto = await raySelf.vetoByOwner({
      targetEntryId: evoEntry.entryId,
      ownerProof: 'owner:m31:test',
      reason: 'Double veto must fail',
    })
    expect(doubleVeto.ok).toBe(false)
    expect(doubleVeto.autobiographyEntry.summary).toContain('重复否决已忽略')
    expect(receivedPayloads).toHaveLength(callsBeforeDoubleVeto)

    disposeHandler()

    // 2. Non-taught open skill disk deletion on veto
    const openSkillDir = join(rayHome, 'state', 'skills', 'open-triage')
    mkdirSync(openSkillDir, { recursive: true })
    await writeFile(join(openSkillDir, 'SKILL.md'), '---\nname: open-triage\n---\n# Triage\n', 'utf8')
    raySelf.registerCapability('skill:open-triage', {
      kind: 'skill',
      version: '1.0.0',
      active: true,
      provenance: { origin: 'self' },
    })
    const openSkillEntry = raySelf.recordAutobiography({
      kind: 'skill-adopted',
      summary: 'Adopted open-triage skill',
      reason: 'Owner verified workflow',
      targetRef: 'skill:open-triage',
    })
    await raySelf.vetoByOwner({
      targetEntryId: openSkillEntry.entryId,
      ownerProof: 'owner:m31:test',
      reason: 'Remove open skill',
    })
    expect(existsSync(openSkillDir)).toBe(false)
    expect(raySelf.snapshot().manifest.capabilities['skill:open-triage']?.active).toBe(false)

    // Repeat veto by capability prefix on an already inactive skill must return ok=false cleanly
    const repeatCapVeto = await raySelf.vetoByOwner({
      targetCapabilityId: 'skill:open-triage',
      ownerProof: 'owner:m31:test',
      reason: 'Repeat capability veto must be idempotent no-op',
    })
    expect(repeatCapVeto.ok).toBe(false)
    expect(repeatCapVeto.revertedCapabilityId).toBeUndefined()

    // Explicit targetEntryId on non-revocable entries (kernel-proposal, bootstrap) must return ok=false without mutating proposals or recording targetRef
    const proposal = raySelf.proposeKernelChange({
      section: 'energy',
      patch: { maxConcurrentWorkers: 6 },
      summary: 'Raise worker cap',
      reason: 'Need more concurrency',
    })
    const autoAfterProposal = raySelf.readAutobiography(50)
    const kpropEntry = autoAfterProposal.find(e => e.kind === 'kernel-proposal' && e.targetRef === proposal.proposalId)
    const bootEntry = autoAfterProposal.find(e => e.kind === 'bootstrap')
    expect(kpropEntry).toBeDefined()
    expect(bootEntry).toBeDefined()

    const kpropVeto = await raySelf.vetoByOwner({
      targetEntryId: kpropEntry!.entryId,
      ownerProof: 'owner:m31:test',
      reason: 'Cannot veto kernel-proposal via /veto',
    })
    expect(kpropVeto.ok).toBe(false)
    expect(kpropVeto.vetoedEntryId).toBeUndefined()
    expect(kpropVeto.autobiographyEntry.targetRef).toBeUndefined()
    expect(raySelf.snapshot().proposals.find(p => p.proposalId === proposal.proposalId)?.status).toBe('pending')

    const bootVeto = await raySelf.vetoByOwner({
      targetEntryId: bootEntry!.entryId,
      ownerProof: 'owner:m31:test',
      reason: 'Cannot veto bootstrap via /veto',
    })
    expect(bootVeto.ok).toBe(false)
    expect(bootVeto.vetoedEntryId).toBeUndefined()
    expect(bootVeto.autobiographyEntry.targetRef).toBeUndefined()

    // 3. taught-capability-backups.json cleaned consistently even when veto handler returns true
    const backupsPath = join(rayHome, 'state', 'taught-capability-backups.json')
    mkdirSync(join(rayHome, 'state', 'skills', 'taught-cap-clean'), { recursive: true })
    await writeFile(join(rayHome, 'state', 'skills', 'taught-cap-clean', 'SKILL.md'), '# skill', 'utf8')
    const taughtEntry = raySelf.recordAutobiography({
      kind: 'skill-adopted',
      summary: 'Taught skill',
      reason: 'Teaching pack',
      targetRef: 'skill:taught-cap-clean',
    })
    await writeFile(backupsPath, JSON.stringify({
      'skill:taught-cap-clean': null,
    }, null, 2), 'utf8')
    const disposeSkillHandler = raySelf.registerVetoHandler(async () => true)
    await raySelf.vetoByOwner({
      targetEntryId: taughtEntry.entryId,
      ownerProof: 'owner:m31:test',
      reason: 'Undo taught skill with active handler',
    })
    disposeSkillHandler()
    const backupsAfter = JSON.parse(await readFile(backupsPath, 'utf8')) as Record<string, unknown>
    expect(backupsAfter['skill:taught-cap-clean']).toBeUndefined()

    await ctx.fiber.dispose()
  })

  test('M3.1 vetoByOwner normalizes rule:/evolution: aliases, prevents repeat veto, and bare /veto skips inactive capability entries', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-m31-alias-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')

    const ctx = new Context()
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()

    const initialName = raySelf.snapshot().selfModel.name
    raySelf.evolveSelfModel({
      name: 'RayAliasCheck',
      reason: 'Earlier self-model change',
    })

    // Inactive plugin-adopted entry with no active manifest/adapter must be skipped by bare /veto
    raySelf.recordAutobiography({
      kind: 'plugin-adopted',
      summary: 'Already inactive plugin',
      reason: 'Historical test entry',
      targetRef: 'plugin:already-inactive',
    })
    raySelf.registerCapability('plugin:already-inactive', {
      kind: 'plugin',
      version: '1.0.0',
      active: false,
      provenance: { origin: 'self' },
    })

    // Evolution rule logged as evolution:<id>, vetoed via rule:<id>
    let ruleActive = true
    const evoEntry = raySelf.recordAutobiography({
      kind: 'evolution-adopted',
      summary: 'Adopted rule-alias-1',
      reason: 'Alias test',
      targetRef: 'evolution:rule-alias-1',
    })
    const disposeEvoHandler = raySelf.registerVetoHandler(async input => {
      const ref = input.targetCapabilityId ?? input.targetRef
      if (ref === 'rule:rule-alias-1' || ref === 'evolution:rule-alias-1') {
        if (!ruleActive) return false
        ruleActive = false
        return true
      }
      return false
    })

    const vetoViaRuleAlias = await raySelf.vetoByOwner({
      targetCapabilityId: 'rule:rule-alias-1',
      ownerProof: 'owner:m31:alias-1',
      reason: 'Veto via rule: alias',
    })
    expect(vetoViaRuleAlias.ok).toBe(true)
    expect(vetoViaRuleAlias.vetoedEntryId).toBe(evoEntry.entryId)
    expect(raySelf.readAutobiography(20).find(e => e.entryId === evoEntry.entryId)?.vetoed).toBe(true)

    const repeatViaEvolutionPrefix = await raySelf.vetoByOwner({
      targetCapabilityId: 'evolution:rule-alias-1',
      ownerProof: 'owner:m31:alias-2',
      reason: 'Repeat veto via evolution: prefix',
    })
    expect(repeatViaEvolutionPrefix.ok).toBe(false)

    // Bare /veto skips vetoed evolution entry + inactive plugin entry, reverting earlier evolveSelfModel
    const bareVeto = await raySelf.vetoByOwner({
      ownerProof: 'owner:m31:alias-bare',
      reason: 'Bare veto reverts earlier self-model change',
    })
    expect(bareVeto.ok).toBe(true)
    expect(bareVeto.selfModel.name).toBe(initialName)

    disposeEvoHandler()
    await ctx.fiber.dispose()
  })

  test('M3.1 vetoByOwner rejects reflection autobiography entries even when targetRef references an existing skill', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-m31-reflection-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')

    const ctx = new Context()
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()

    mkdirSync(join(rayHome, 'state', 'skills', 'existing'), { recursive: true })
    await writeFile(join(rayHome, 'state', 'skills', 'existing', 'SKILL.md'), '# existing', 'utf8')
    raySelf.registerCapability('skill:existing', {
      kind: 'skill',
      version: '1.0.0',
      active: true,
      provenance: { origin: 'self' },
    })

    const reflEntry = raySelf.recordAutobiography({
      kind: 'reflection',
      summary: 'Reflected on existing skill usage',
      reason: 'Periodic reflection note',
      targetRef: 'skill:existing',
    })

    const explicitVeto = await raySelf.vetoByOwner({
      targetEntryId: reflEntry.entryId,
      ownerProof: 'owner:m31:reflection-test',
      reason: 'Must not revoke reflection entry',
    })
    expect(explicitVeto.ok).toBe(false)
    expect(explicitVeto.vetoedEntryId).toBeUndefined()
    expect(explicitVeto.autobiographyEntry.targetRef).toBeUndefined()
    expect(raySelf.snapshot().manifest.capabilities['skill:existing']?.active).toBe(true)
    expect(existsSync(join(rayHome, 'state', 'skills', 'existing', 'SKILL.md'))).toBe(true)

    const bareVeto = await raySelf.vetoByOwner({
      ownerProof: 'owner:m31:reflection-bare',
      reason: 'Bare veto must also skip reflection entry',
    })
    expect(bareVeto.ok).toBe(false)
    expect(raySelf.snapshot().manifest.capabilities['skill:existing']?.active).toBe(true)
    expect(existsSync(join(rayHome, 'state', 'skills', 'existing', 'SKILL.md'))).toBe(true)

    await ctx.fiber.dispose()
  })

  test('SM1a extraWritableRoots is Body-Kernel-owned (owner approval only) and resolveTurnIsolationScope latches taint monotonically', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-sm1a-kernel-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')
    const extraDir = join(root, 'owner-extra-dir')
    mkdirSync(extraDir, { recursive: true })

    const ctx = new Context()
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()

    // Initially empty; Ray proposing a writable-roots change does not activate it until owner approves.
    expect(policy.getExtraWritableRoots()).toEqual([])
    const proposal = raySelf.proposeKernelChange({
      section: 'writable-roots',
      summary: 'Allow owner extra dir',
      reason: 'Owner needs access to external build directory',
      patch: { extraWritableRoots: [extraDir, '/', '/etc', join(rayHome, 'kernel')] },
    })
    expect(policy.getExtraWritableRoots()).toEqual([])

    // Owner approves -> extraDir is added, overbroad/kernel paths are filtered out.
    const decision = raySelf.applyOwnerKernelDecision(proposal.proposalId, 'approved', 'owner:sm1a-proof')
    expect(decision.kernel.extraWritableRoots).toEqual([extraDir])
    expect(policy.getExtraWritableRoots()).toEqual([extraDir])

    // Monotonic TurnIsolationScope provider hook
    const disposeUntainted = policy.registerTurnIsolationScopeProvider(sessionId => ({
      ...(sessionId !== undefined ? { sessionId } : {}),
      tainted: false,
    }))
    const disposeTainted = policy.registerTurnIsolationScopeProvider(sessionId => ({
      ...(sessionId !== undefined ? { sessionId } : {}),
      tainted: true,
      boundWorkspace: extraDir,
    }))
    expect(policy.resolveTurnIsolationScope('sess-1')).toMatchObject({
      sessionId: 'sess-1',
      tainted: true,
      boundWorkspace: extraDir,
    })
    disposeTainted()
    expect(policy.resolveTurnIsolationScope('sess-1')).toMatchObject({
      tainted: false,
    })
    disposeUntainted()

    await ctx.fiber.dispose()
  })

  test('FH2 rewritePersonaPrefixWithoutModel strips all {{model}} occurrences from deployment:persona-prefix when multiple appear', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-multi-model-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')

    for (const prefix of [
      'You are a coding agent powered by the {{model}} model. Secondary {{model}} mention.',
      'Custom assistant powered by {{model}}. Fallback {{model}}.',
    ]) {
      const ctx = new Context()
      await mountSystemPromptDeps(ctx)
      await ctx.plugin(SystemPrompt, { personaPrefix: prefix })
      ctx.systemPrompt.variable('model', (arg: unknown) => {
        const rec = arg as { modelSelection?: { model?: string } } | undefined
        return rec?.modelSelection?.model
      })
      await ctx.plugin(ToolRuntime)
      await ctx.plugin(NativeToolRegistry)
      await ctx.plugin(ApprovalService, { policy: 'never' })
      const service = new AssistantPolicyService(ctx, {
        databasePath: join(root, `policy-${Math.random().toString(36).slice(2)}.sqlite`),
        rayHome,
        proposalMaintenanceIntervalMs: 0,
      })
      await service.raySelf!.whenReady()
      service.raySelf!.setSessionRole('ray-multi-model', 'front-consciousness')

      const agent = makeAgent(ctx, 'ray-multi-model', workspace)
      const assembly = await ctx.systemPrompt.assemble({
        scope: agent,
        agent,
        modelSelection: { provider: 'mock', model: 'm-alpha' },
      } as never)
      const prefixSection = assembly.sections.find(s => s.name === 'deployment:persona-prefix')
      expect(prefixSection).toBeDefined()
      expect(prefixSection!.text).not.toContain('{{model}}')
      expect(prefixSection!.text).toContain('the active model')
      const rendered = renderPrompt(assembly)
      expect(rendered).not.toContain('{{model}}')
      const firstLine = rendered.split('\n')[0]!
      expect(firstLine).not.toContain('m-alpha')
      expect(rendered.endsWith('Current runtime model: m-alpha.')).toBe(true)

      await ctx.fiber.dispose()
    }
  })

  test('renders sandbox mount clarification in ray:self-state when workspace is active', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-sandbox-hint-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')

    const ctx = new Context()
    await mountSystemPromptDeps(ctx)
    await ctx.plugin(SystemPrompt, { personaPrefix: 'You are Ray.' })
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(ApprovalService, { policy: 'never' })
    const service = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await service.raySelf!.whenReady()
    service.raySelf!.setSessionRole('ray-sandbox-hint', 'front-consciousness')

    const agent = makeAgent(ctx, 'ray-sandbox-hint', workspace)
    const assembly = await ctx.systemPrompt.assemble({ scope: agent, agent } as never)
    const stateCtx = assembly.contexts.find(c => c.name === 'ray:self-state')
    expect(stateCtx).toBeDefined()
    expect(stateCtx!.text).toContain(`当前工作区：${workspace}`)
    expect(stateCtx!.text).toContain('Ray OS 沙箱')
    expect(stateCtx!.text).toContain('非宿主机物理磁盘只读')

    await ctx.fiber.dispose()
  })

  test('Contract 5: filters protected $RAY_HOME subpaths from glob/grep/list_dir tools/post-execute results across shapes & symlinks', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-post-filter-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')
    mkdirSync(workspace, { recursive: true })
    mkdirSync(join(rayHome, 'reflections'), { recursive: true })
    await writeFile(join(rayHome, 'reflections', 'note.md'), 'Keep body kernel immutable.\n', 'utf8')
    const symlinkIntoKernel = join(workspace, 'kernel-leak-link')
    symlinkSync(join(rayHome, 'kernel', 'kernel.json'), symlinkIntoKernel)

    const ctx = new Context()
    await mountSystemPromptDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(ApprovalService, { policy: 'never' })
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    ctx.tools.register(defineTool({
      name: 'glob',
      description: 'glob fixture',
      parameters: { path: { type: 'string' }, pattern: { type: 'string' } },
      output: {
        schema: {
          type: 'object',
          properties: { files: { type: 'array', items: { type: 'string' }, required: true } },
          additionalProperties: false,
        },
        render: (_args, value) => [{ type: 'text', text: value.files.join('\n') }],
      },
      async execute() {
        return {
          files: [
            join(rayHome, 'kernel', 'kernel.json'),
            'energy/energy.sqlite',
            'credentials/token.json',
            'credentials-keychain/secret.key',
            '.env.local',
            symlinkIntoKernel,
            join(rayHome, 'reflections', 'note.md'),
            'self/self-model.json',
          ],
        }
      },
    }))

    ctx.tools.register(defineTool({
      name: 'grep',
      description: 'grep fixture',
      parameters: { path: { type: 'string' }, pattern: { type: 'string' } },
      output: {
        schema: { type: 'string' },
        render: (_args, value) => [{ type: 'text', text: value }],
      },
      async execute() {
        return [
          `${join(rayHome, 'kernel', 'kernel.json')}:2:  "strictOwnerPrecedence": true`,
          'energy/energy.sqlite-wal:1:secret-wal',
          'reflections/note.md:1:Keep body kernel immutable.',
        ].join('\n')
      },
    }))

    ctx.tools.register(defineTool({
      name: 'list_dir',
      description: 'list_dir fixture',
      parameters: { path: { type: 'string' } },
      output: {
        schema: {
          type: 'object',
          properties: { entries: { type: 'array', items: { type: 'object', additionalProperties: true }, required: true } },
          additionalProperties: false,
        },
        render: (_args, value) => [{ type: 'text', text: JSON.stringify(value.entries) }],
      },
      async execute() {
        return {
          entries: [
            { name: 'kernel/', type: 'dir' },
            { name: 'energy', type: 'dir' },
            { name: 'credentials/', type: 'dir' },
            { name: 'credentials-keychain', type: 'dir' },
            { filepath: join(rayHome, 'kernel', 'kernel.json') },
            { name: 'reflections/', type: 'dir' },
            { name: 'self/', type: 'dir' },
          ],
        }
      },
    }))

    ctx.tools.register(defineTool({
      name: 'search_files',
      description: 'formatted text search fixture',
      parameters: { path: { type: 'string' }, pattern: { type: 'string' } },
      output: {
        schema: { type: 'string' },
        render: (_args, value) => [{ type: 'text', text: value }],
      },
      async execute() {
        return [
          '[DIR] kernel/',
          '- energy/',
          'd credentials',
          '  ./kernel/kernel.json',
          '["self/a.md","kernel/kernel.json"]',
          '{"filepath":"kernel/kernel.json"}',
          '["self/a.md","energy/ledger.db"]',
          '{"filepath":"credentials/token.json"}',
          'self/a.md,credentials-keychain/entry',
          'self/a.md,kernel/kernel.json',
          '[FILE] <kernel/kernel.json>',
          `Match in ${join(rayHome, 'self', 'notes.md')}:12: ${join(rayHome, 'kernel', 'kernel.json')}`,
          `safe=${join(rayHome, 'self', 'a.md')} leak=${join(rayHome, 'kernel', 'kernel.json')}`,
          `${join(rayHome, 'self', 'notes.md')} -> ${join(rayHome, 'kernel', 'kernel.json')}`,
          `${join(rayHome, 'self', 'notes.md')}:12:check ${join(rayHome, 'kernel', 'kernel.json')}`,
          `self/notes.md:12:check ${join(rayHome, 'kernel', 'kernel.json')}`,
          '[FILE] self/notes.md',
        ].join('\n')
      },
    }))

    const agent = makeAgent(ctx, 'ray-post-filter-sess', workspace)
    const rayCwdAgent = makeAgent(ctx, 'ray-post-filter-ray-cwd', rayHome)
    const globBatch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId('glob-1'),
        name: 'glob',
        arguments: JSON.stringify({ path: rayHome, pattern: '**/*' }),
      }],
      agent,
      signal: new AbortController().signal,
    })
    const globRes = globBatch.results[0]!.result
    expect(globRes.isError).toBe(false)
    expect(globRes.value).toEqual({
      files: [join(rayHome, 'reflections', 'note.md'), 'self/self-model.json'],
    })
    expect(JSON.stringify(globRes.content)).not.toContain('kernel.json')
    expect(JSON.stringify(globRes.content)).not.toContain('energy.sqlite')
    expect(JSON.stringify(globRes.content)).not.toContain('credentials')
    expect(JSON.stringify(globRes.content)).not.toContain('.env.local')

    // grep with pattern='kernel' succeeds even when session.header.cwd === rayHome
    const grepRayCwdBatch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId('grep-ray-cwd'),
        name: 'grep',
        arguments: JSON.stringify({ path: rayHome, pattern: 'kernel' }),
      }],
      agent: rayCwdAgent,
      signal: new AbortController().signal,
    })
    expect(grepRayCwdBatch.results[0]!.result.isError).toBe(false)
    expect(grepRayCwdBatch.results[0]!.result.value).toBe('reflections/note.md:1:Keep body kernel immutable.')

    // Direct protected path on grep remains blocked
    const grepDirectProtectedBatch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId('grep-protected'),
        name: 'grep',
        arguments: JSON.stringify({ path: join(rayHome, 'kernel'), pattern: 'strict' }),
      }],
      agent: rayCwdAgent,
      signal: new AbortController().signal,
    })
    expect(grepDirectProtectedBatch.results[0]!.result.isError).toBe(true)
    expect(JSON.stringify(grepDirectProtectedBatch.results[0]!.result)).toContain('RAY_KERNEL_WRITE_DENIED')

    // Formatted list_dir / multi-path lines and lowercase filepath keys are scrubbed, while genuine <safe-file>:<line>:<content> hits survive
    const formattedSearchBatch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId('search-formatted'),
        name: 'search_files',
        arguments: JSON.stringify({ path: rayHome, pattern: 'kernel' }),
      }],
      agent: rayCwdAgent,
      signal: new AbortController().signal,
    })
    const formattedRes = formattedSearchBatch.results[0]!.result
    expect(formattedRes.isError).toBe(false)
    expect(formattedRes.value).toBe([
      `${join(rayHome, 'self', 'notes.md')}:12:check ${join(rayHome, 'kernel', 'kernel.json')}`,
      `self/notes.md:12:check ${join(rayHome, 'kernel', 'kernel.json')}`,
      '[FILE] self/notes.md',
    ].join('\n'))

    const grepBatch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId('grep-1'),
        name: 'grep',
        arguments: JSON.stringify({ path: rayHome, pattern: 'kernel' }),
      }],
      agent,
      signal: new AbortController().signal,
    })
    const grepRes = grepBatch.results[0]!.result
    expect(grepRes.isError).toBe(false)
    expect(grepRes.value).toBe('reflections/note.md:1:Keep body kernel immutable.')

    const listBatch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId('list-1'),
        name: 'list_dir',
        arguments: JSON.stringify({ path: rayHome }),
      }],
      agent,
      signal: new AbortController().signal,
    })
    const listRes = listBatch.results[0]!.result
    expect(listRes.isError).toBe(false)
    expect(listRes.value).toEqual({
      entries: [
        { name: 'reflections/', type: 'dir' },
        { name: 'self/', type: 'dir' },
      ],
    })

    await ctx.fiber.dispose()
  })

  test('Contract 5: evolveSelfModel allows 0, 1, and 5 active stageGoals while rejecting empty title/completionCriteria', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-stage-goals-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()
    const now = Date.now()
    const makeGoal = (n: number) => ({
      id: `goal-${n}`,
      title: `Goal ${n}`,
      completionCriteria: `Criteria ${n}`,
      targetHorizonDays: 7,
      status: 'active' as const,
      createdAt: now,
      updatedAt: now,
    })

    expect(raySelf.evolveSelfModel({ reason: 'Cold start 0 goals', stageGoals: [] }).selfModel.stageGoals).toHaveLength(0)
    expect(raySelf.evolveSelfModel({ reason: 'Single focus goal', stageGoals: [makeGoal(1)] }).selfModel.stageGoals).toHaveLength(1)
    expect(raySelf.evolveSelfModel({
      reason: 'Five concurrent goals',
      stageGoals: [1, 2, 3, 4, 5].map(makeGoal),
    }).selfModel.stageGoals).toHaveLength(5)
    expect(() => raySelf.evolveSelfModel({
      reason: 'Invalid empty title',
      stageGoals: [{ ...makeGoal(1), title: '   ' }],
    })).toThrow(/title and completionCriteria/u)
    expect(() => raySelf.evolveSelfModel({
      reason: 'Invalid empty criteria',
      stageGoals: [{ ...makeGoal(1), completionCriteria: '   ' }],
    })).toThrow(/title and completionCriteria/u)

    await ctx.fiber.dispose()
  })

  test('Contract 5: vetoByOwner supports memory-consolidation: and wiki: targets for 1-turn rollback and idempotent double-veto', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-home-veto-mc-wiki-'))
    tempDirs.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()

    const revertedTargets: string[] = []
    const activeConsolidations = new Set(['mc-100'])
    const activeWikiRevisions = new Set(['wiki:arch:2'])
    const disposeHandler = raySelf.registerVetoHandler(async (input) => {
      const ref = input.targetRef ?? input.targetCapabilityId ?? ''
      if (ref.startsWith('memory-consolidation:')) {
        const id = ref.slice('memory-consolidation:'.length)
        if (!activeConsolidations.has(id)) return false
        activeConsolidations.delete(id)
        revertedTargets.push(ref)
        return true
      }
      if (ref.startsWith('wiki:')) {
        if (!activeWikiRevisions.has(ref)) return false
        activeWikiRevisions.delete(ref)
        revertedTargets.push(ref)
        return true
      }
      return false
    })

    const mcEntry = raySelf.recordAutobiography({
      kind: 'memory-consolidation',
      summary: 'Merged conflicting preference memories',
      reason: 'Autonomous reflection consolidation',
      targetRef: 'memory-consolidation:mc-100',
    })
    const wikiEntry = raySelf.recordAutobiography({
      kind: 'wiki-update',
      summary: 'Updated arch page rev 2',
      reason: 'Autonomous wiki synthesis',
      targetRef: 'wiki:arch:2',
    })

    // 1. Bare /veto reverts latest revocable entry (wiki:arch:2)
    const bareVeto = await raySelf.vetoByOwner({
      ownerProof: 'owner:test',
      reason: 'Revert latest wiki update',
    })
    expect(bareVeto.ok).toBe(true)
    expect(bareVeto.vetoedEntryId).toBe(wikiEntry.entryId)
    expect(revertedTargets).toContain('wiki:arch:2')
    expect(activeWikiRevisions.has('wiki:arch:2')).toBe(false)

    // 2. Prefix lookup by capability target `memory-consolidation:mc-100`
    const mcVeto = await raySelf.vetoByOwner({
      targetCapabilityId: 'memory-consolidation:mc-100',
      ownerProof: 'owner:test',
      reason: 'Revert memory consolidation',
    })
    expect(mcVeto.ok).toBe(true)
    expect(mcVeto.vetoedEntryId).toBe(mcEntry.entryId)
    expect(revertedTargets).toContain('memory-consolidation:mc-100')
    expect(activeConsolidations.has('mc-100')).toBe(false)

    // 3. Double veto is idempotent no-op
    const doubleVeto = await raySelf.vetoByOwner({
      targetEntryId: mcEntry.entryId,
      ownerProof: 'owner:test',
    })
    expect(doubleVeto.ok).toBe(false)

    // 4. Page-level wiki:<pageId> targetCapabilityId matches wiki:<pageId>:<rev>
    activeWikiRevisions.add('wiki:arch:3')
    const wikiRev3 = raySelf.recordAutobiography({
      kind: 'wiki-update',
      summary: 'Updated arch page rev 3',
      reason: 'Follow-up wiki update',
      targetRef: 'wiki:arch:3',
    })
    const wikiPageVeto = await raySelf.vetoByOwner({
      targetCapabilityId: 'wiki:arch',
      ownerProof: 'owner:test',
      reason: 'Revert arch page update',
    })
    expect(wikiPageVeto.ok).toBe(true)
    expect(wikiPageVeto.vetoedEntryId).toBe(wikiRev3.entryId)
    expect(activeWikiRevisions.has('wiki:arch:3')).toBe(false)

    // 5. Repeat targetCapabilityId veto is idempotent even with a stateless true-returning handler
    disposeHandler()
    let statelessCalls = 0
    const disposeStateless = raySelf.registerVetoHandler(async () => {
      statelessCalls += 1
      return true
    })
    raySelf.recordAutobiography({
      kind: 'wiki-update',
      summary: 'Updated page-abc rev 1',
      reason: 'Autonomous wiki synthesis',
      targetRef: 'wiki:page-abc:rev-1',
    })
    const firstStatelessVeto = await raySelf.vetoByOwner({
      targetCapabilityId: 'wiki:page-abc',
      ownerProof: 'owner:test',
    })
    expect(firstStatelessVeto.ok).toBe(true)
    expect(statelessCalls).toBe(1)

    const secondStatelessVeto = await raySelf.vetoByOwner({
      targetCapabilityId: 'wiki:page-abc',
      ownerProof: 'owner:test',
    })
    expect(secondStatelessVeto.ok).toBe(false)
    expect(statelessCalls).toBe(1)

    disposeStateless()
    await ctx.fiber.dispose()
  })

  test('Tier 5: blocks file://localhost, percent-encoded kernel paths, and args.cwd/working_dir relative kernel paths across all tools', async () => {
    const tmpRoot = await mkdtemp(join(tmpdir(), 'ray-t5-kernel-'))
    tempDirs.push(tmpRoot)
    const rayHome = join(tmpRoot, 'ray-home')
    const workspace = join(tmpRoot, 'workspace')
    mkdirSync(workspace, { recursive: true })
    const ctx = new Context()
    try {
      await ctx.plugin(AssistantPolicyService, {
        rayHome,
        databasePath: join(tmpRoot, 'policy.sqlite'),
        proposalMaintenanceIntervalMs: 0,
        rules: [],
      })
      const rhr = ctx.assistantPolicy.raySelf!
      const execFor = (name: string, callId: string, args: Record<string, unknown>) => ({
        name,
        callId: ToolCallId(callId),
        rootCallId: ToolCallId(callId),
        token: {} as never,
        arguments: args,
        signal: new AbortController().signal,
        agent: { session: { header: { cwd: workspace } } } as never,
      })

      const encodedDenied = rhr.inspectToolExecutionForKernel(execFor('read_file', 'k-enc', {
        file_path: `file://${rayHome}/%6b%65%72%6e%65%6c/kernel.json`,
      }))
      expect(encodedDenied).toBeTruthy()

      const localhostDenied = rhr.inspectToolExecutionForKernel(execFor('read_file', 'k-localhost', {
        file_path: `file://localhost${rayHome}/%6b%65%72%6e%65%6c/kernel.json`,
      }))
      expect(localhostDenied).toBeTruthy()

      const malformedPercentSafe = rhr.inspectToolExecutionForKernel(execFor('read_file', 'k-malformed', {
        file_path: `${workspace}/100%ZZ-safe.txt`,
      }))
      expect(malformedPercentSafe).toBeUndefined()

      for (const baseKey of ['cwd', 'working_dir', 'workingDirectory', 'dir', 'directory', 'root', 'base_dir', 'basedir']) {
        const denied = rhr.inspectToolExecutionForKernel(execFor('read_file', `k-${baseKey}`, {
          [baseKey]: rayHome,
          file_path: 'kernel/kernel.json',
        }))
        expect(denied, `${baseKey} should block relative kernel path`).toBeTruthy()
      }

      const patchDenied = rhr.inspectToolExecutionForKernel(execFor('apply_patch', 'k-patch-cwd', {
        workingDirectory: rayHome,
        patch: '*** Begin Patch\n*** Update File: kernel/kernel.json\n@@\n*** End Patch',
      }))
      expect(patchDenied).toBeTruthy()

      const safeCwdAllowed = rhr.inspectToolExecutionForKernel(execFor('read_file', 'k-safe-cwd', {
        cwd: rayHome,
        file_path: 'memories/safe.md',
      }))
      expect(safeCwdAllowed).toBeUndefined()
    } finally {
      await ctx.fiber.dispose()
    }
  })

  test('Tier 5: filters protected Ray Home entries when search tools use search_path/search_directory/target_dir/target_directory/folder/base_dir/basedir/working_dir/workingDirectory', async () => {
    const tmpRoot = await mkdtemp(join(tmpdir(), 'ray-t5-search-'))
    tempDirs.push(tmpRoot)
    const rayHome = join(tmpRoot, 'ray-home')
    const workspace = join(tmpRoot, 'workspace')
    mkdirSync(join(rayHome, 'memories'), { recursive: true })
    mkdirSync(workspace, { recursive: true })
    const ctx = new Context()
    try {
      await ctx.plugin(AssistantPolicyService, {
        rayHome,
        databasePath: join(tmpRoot, 'policy.sqlite'),
        proposalMaintenanceIntervalMs: 0,
        rules: [],
      })
      const filterHandler = ctx.assistantPolicy.raySelf!.createSearchResultFilterPostExecuteHandler()
      for (const key of [
        'search_path',
        'search_directory',
        'target_dir',
        'target_directory',
        'folder',
        'base_dir',
        'basedir',
        'working_dir',
        'workingDirectory',
      ]) {
        const exec = {
          name: 'glob',
          callId: ToolCallId(`c-${key}`),
          rootCallId: ToolCallId(`c-${key}`),
          token: {} as never,
          arguments: { [key]: rayHome, pattern: '**/*' },
          signal: new AbortController().signal,
          agent: { session: { header: { cwd: workspace } } },
        } as never
        const result = {
          isError: false as const,
          value: ['kernel/kernel.json', 'energy/ledger.json', 'credentials/secrets.json', 'memories/safe.md'],
          content: [{ type: 'text' as const, text: 'kernel/kernel.json\nmemories/safe.md' }],
        }
        const out = await filterHandler(exec, result, async () => ({ kind: 'accept', value: result.value }))
        expect((out as { value?: unknown[] }).value, `key ${key} leaked protected paths`).toEqual(['memories/safe.md'])
      }
    } finally {
      await ctx.fiber.dispose()
    }
  })

  test('Regression: search filter stays fast on large single-line JSON grep outputs without exponential token explosion while still blocking protected leaks', async () => {
    const tmpRoot = await mkdtemp(join(tmpdir(), 'ray-large-grep-'))
    tempDirs.push(tmpRoot)
    const rayHome = join(tmpRoot, 'ray-home')
    const workspace = join(tmpRoot, 'workspace')
    mkdirSync(join(rayHome, 'memories'), { recursive: true })
    mkdirSync(workspace, { recursive: true })
    const safeFile = join(workspace, 'huge-article.json')
    // Simulate a 180 KiB single-line JSON document with thousands of `=`/`:`/`\"` tokens
    // plus a benign prose mention of kernel/kernel.json.
    const chunk = '\\"attr=1=2=3=4=5:6:7\\" https://example.com/a/b/c?x=1&y=2 </span> '
    const hugeLine = `${chunk.repeat(2_800)}note mentioning ${join(rayHome, 'kernel', 'kernel.json')}`
    await writeFile(safeFile, hugeLine, 'utf8')
    const symlinkIntoKernel = join(workspace, 'kernel-leak-link.json')
    symlinkSync(join(rayHome, 'kernel', 'kernel.json'), symlinkIntoKernel)

    const ctx = new Context()
    try {
      await ctx.plugin(AssistantPolicyService, {
        rayHome,
        databasePath: join(tmpRoot, 'policy.sqlite'),
        proposalMaintenanceIntervalMs: 0,
        rules: [],
      })
      const filterHandler = ctx.assistantPolicy.raySelf!.createSearchResultFilterPostExecuteHandler()

      // 1. Structured flat grep result (`dsh-tool-fs-search` shape): protected path stripped, safe huge-line hit preserved fast.
      const grepExec = {
        name: 'grep',
        callId: ToolCallId('c-huge-grep'),
        rootCallId: ToolCallId('c-huge-grep'),
        token: {} as never,
        arguments: { path: workspace, pattern: 'attr' },
        signal: new AbortController().signal,
        agent: { session: { header: { cwd: workspace } } },
      } as never
      const grepValue = {
        matches: [
          { path: join(rayHome, 'kernel', 'kernel.json'), lineNumber: 1, line: 'strictOwnerPrecedence' },
          { path: symlinkIntoKernel, lineNumber: 1, line: 'symlink leak' },
          { path: safeFile, lineNumber: 1, line: hugeLine },
        ],
      }
      const grepResult = {
        isError: false as const,
        value: grepValue,
        content: [{ type: 'text' as const, text: `${safeFile}\nLine 1: ${hugeLine.slice(0, 512)}` }],
      }
      const t0 = performance.now()
      const grepOut = await filterHandler(grepExec, grepResult, async () => ({ kind: 'accept', value: grepValue }))
      const grepMs = performance.now() - t0
      expect(grepMs).toBeLessThan(1_000)
      expect((grepOut as { value?: { matches: Array<{ path: string; line: string }> } }).value?.matches).toEqual([
        { path: safeFile, lineNumber: 1, line: hugeLine },
      ])

      // 2. Raw text search output with 180 KiB single line + embedded deep `=`/`:` protected leak + symlink leak.
      const textExec = {
        name: 'search_files',
        callId: ToolCallId('c-huge-text'),
        rootCallId: ToolCallId('c-huge-text'),
        token: {} as never,
        arguments: { path: workspace, pattern: 'attr' },
        signal: new AbortController().signal,
        agent: { session: { header: { cwd: workspace } } },
      } as never
      const rawText = [
        chunk.repeat(2_800),
        `a=b=c=d=e=f=g=h=i=j=${join(rayHome, 'credentials', 'token.json')}`,
        `prefix:${symlinkIntoKernel}`,
        'safe-marker-line',
      ].join('\n')
      const textResult = {
        isError: false as const,
        value: rawText,
        content: [{ type: 'text' as const, text: rawText }],
      }
      const t1 = performance.now()
      const textOut = await filterHandler(textExec, textResult, async () => ({ kind: 'accept', value: rawText }))
      const textMs = performance.now() - t1
      expect(textMs).toBeLessThan(1_500)
      const filteredText = String((textOut as { value?: string }).value ?? '')
      expect(filteredText).not.toContain('credentials/token.json')
      expect(filteredText).not.toContain('kernel-leak-link.json')
      expect(filteredText).toContain('safe-marker-line')
    } finally {
      await ctx.fiber.dispose()
    }
  })

  test('Regression: ray-status-meter never tombstones prior nodes or bumps contentGeneration across multi-step turns when capabilityCatalog is off, and re-emits once after compaction', async () => {
    const tmpRoot = await mkdtemp(join(tmpdir(), 'ray-status-meter-stable-'))
    tempDirs.push(tmpRoot)
    const rayHome = join(tmpRoot, 'ray-home')
    const workspace = join(tmpRoot, 'workspace')
    mkdirSync(workspace, { recursive: true })
    const ctx = new Context()
    try {
      await ctx.plugin(SystemPrompt)
      await ctx.plugin(ToolRuntime)
      await ctx.plugin(AssistantPolicyService, {
        rayHome,
        databasePath: join(tmpRoot, 'policy.sqlite'),
        proposalMaintenanceIntervalMs: 0,
        capabilityCatalog: false,
        rules: [],
      })
      await ctx.assistantPolicy.raySelf!.whenReady()
      const agent = makeAgent(ctx, 'meter-stable-sess', workspace)
      ctx.assistantPolicy.raySelf!.setSessionRole(String(agent.session.id), 'front-consciousness')

      const { createUserMessage } = await import('@deepseek-ai/dsh-llm')
      const userMsg1 = createUserMessage({ content: [{ type: 'text', text: 'step 1' }], source: { kind: 'user' } })
      agent.session.append('user/message', userMsg1, { surfaceOp: 'append' })

      // Step 1 emits exactly one ray-status-meter without mutating contentGeneration.
      const step1 = await ctx.waterfall('agent/pre-step', {
        agent,
        messages: [userMsg1],
        turn: 1,
        step: 1,
        signal: new AbortController().signal,
      } as never, async () => ({ kind: 'enter' as const, messages: [userMsg1] })) as {
        kind: string
        messages: Array<{ source?: { kind?: string } }>
      }
      expect(step1.kind).toBe('enter')
      const meterMsgs1 = step1.messages.filter(m => m.source?.kind === 'ray-status-meter')
      expect(meterMsgs1).toHaveLength(1)
      for (const m of meterMsgs1) {
        agent.session.append('user/message', m as never, { surfaceOp: 'append' })
      }
      expect(agent.session.surface.contentGeneration).toBe(0)

      // Subsequent tool steps 2..4 within the same turn must NOT tombstone or duplicate ray-status-meter.
      for (const step of [2, 3, 4]) {
        const res = await ctx.waterfall('agent/pre-step', {
          agent,
          messages: [],
          turn: 1,
          step,
          signal: new AbortController().signal,
        } as never, async () => ({ kind: 'enter' as const, messages: [] })) as {
          kind: string
          messages: Array<{ source?: { kind?: string } }>
        }
        expect(res.kind).toBe('enter')
        expect(res.messages.filter(m => m.source?.kind === 'ray-status-meter')).toHaveLength(0)
        expect(agent.session.surface.contentGeneration).toBe(0)
      }

      // After compaction clears the surface (removing the old ray-status-meter), the next step emits once again.
      const surfaceNodes = [...agent.session.surface.nodes]
      const summary = createUserMessage({ content: [{ type: 'text', text: 'compacted summary' }], source: { kind: 'user' } })
      agent.session.append('user/message', summary, {
        surfaceOp: { op: 'replace', startSeq: surfaceNodes[0]!, endSeq: surfaceNodes.at(-1)! },
        sourceEventSeqs: surfaceNodes,
      })
      const genAfterCompact = agent.session.surface.contentGeneration
      const afterCompact = await ctx.waterfall('agent/pre-step', {
        agent,
        messages: [],
        turn: 1,
        step: 5,
        signal: new AbortController().signal,
      } as never, async () => ({ kind: 'enter' as const, messages: [] })) as {
        kind: string
        messages: Array<{ source?: { kind?: string } }>
      }
      expect(afterCompact.messages.filter(m => m.source?.kind === 'ray-status-meter')).toHaveLength(1)
      expect(agent.session.surface.contentGeneration).toBe(genAfterCompact)
    } finally {
      await ctx.fiber.dispose()
    }
  })

  test('Regression: search-result filter blocks relative ..+symlink escapes, dangling symlinks, empty-path grep objects, and grouped grep secret lines while handling 180 KiB grouped content in O(1)', async () => {
    const tmpRoot = await mkdtemp(join(tmpdir(), 'ray-search-edge-'))
    tempDirs.push(tmpRoot)
    const rayHome = join(tmpRoot, 'ray-home')
    const workspace = join(tmpRoot, 'workspace')
    mkdirSync(workspace, { recursive: true })
    const ctx = new Context()
    try {
      await ctx.plugin(SystemPrompt)
      await ctx.plugin(ToolRuntime)
      await ctx.plugin(AssistantPolicyService, {
        rayHome,
        databasePath: join(tmpRoot, 'policy.sqlite'),
        proposalMaintenanceIntervalMs: 0,
        rules: [],
      })
      await ctx.assistantPolicy.raySelf!.whenReady()
      const runtime = ctx.assistantPolicy.raySelf!
      const filterHandler = runtime.createSearchResultFilterPostExecuteHandler()

      const safeFile = join(workspace, 'safe-notes.json')
      const chunk = '{"attr":"1=2:3","x":"a=b:c=d","txt":"童遥 note"},'
      const hugeLine = `${chunk.repeat(3_500)} mention ${join(rayHome, 'kernel', 'body-kernel.json')}`
      await writeFile(safeFile, hugeLine)
      // Symlink to existing kernel directory + dangling symlink into non-existent kernel file
      symlinkSync(join(rayHome, 'kernel'), join(workspace, 'link-to-kernel'))
      symlinkSync(join(rayHome, 'kernel', 'future-secret.json'), join(workspace, 'dangling-kernel-link'))

      const makeExec = (name: string) => ({
        name,
        callId: ToolCallId(`c-edge-${name}`),
        rootCallId: ToolCallId(`c-edge-${name}`),
        token: {} as never,
        arguments: { path: workspace, pattern: '童遥' },
        signal: new AbortController().signal,
        agent: { session: { header: { cwd: workspace } } },
      } as never)

      // 1. Relative `nonexistent/../link-to-kernel/body-kernel.json` and dangling symlink MUST be stripped.
      const escapeText = [
        'nonexistent/../link-to-kernel/body-kernel.json',
        'dangling-kernel-link',
        join(workspace, 'dangling-kernel-link'),
        'safe-notes.json',
      ].join('\n')
      const escapeOut = await filterHandler(
        makeExec('glob'),
        { isError: false as const, value: escapeText, content: [{ type: 'text' as const, text: escapeText }] },
        async () => ({ kind: 'accept', value: escapeText }),
      )
      const escapeFiltered = String((escapeOut as { value?: string }).value ?? '')
      expect(escapeFiltered).not.toContain('link-to-kernel')
      expect(escapeFiltered).not.toContain('dangling-kernel-link')
      expect(escapeFiltered).toContain('safe-notes.json')

      // 2. Empty `path: ""` flat grep entry must NOT bypass filtering.
      const spoofedValue = {
        matches: [
          { path: '', lineNumber: 1, line: join(rayHome, 'kernel', 'body-kernel.json') },
          { path: safeFile, lineNumber: 1, line: 'benign line' },
        ],
      }
      const spoofedOut = await filterHandler(
        makeExec('grep'),
        { isError: false as const, value: spoofedValue, content: [{ type: 'text' as const, text: 'ok' }] },
        async () => ({ kind: 'accept', value: spoofedValue }),
      )
      const spoofedMatches = (spoofedOut as { value?: { matches: Array<{ path: string; line: string }> } }).value?.matches ?? []
      expect(spoofedMatches).toEqual([
        { path: '', lineNumber: 1, line: '' },
        { path: safeFile, lineNumber: 1, line: 'benign line' },
      ])

      // 3. Grouped `grep` `Found N matches\n\n<path>\nLine N: <content>`:
      //    - Protected file header + its `Line 1: API_KEY=...` content line MUST BOTH be stripped.
      //    - Safe file header + 180 KiB `Line 6: ...` (even mentioning kernel path in prose) MUST survive fast.
      const groupedContent = [
        'Found 2 matches',
        '',
        join(rayHome, 'credentials', 'secret.env'),
        'Line 1: API_KEY=super_secret_token_should_not_leak',
        '',
        safeFile,
        `Line 6: ${hugeLine}`,
      ].join('\n')
      const t0 = performance.now()
      const groupedOut = await filterHandler(
        makeExec('grep'),
        { isError: false as const, value: null, content: [{ type: 'text' as const, text: groupedContent }] },
        async () => ({ kind: 'accept' }),
      )
      const groupedMs = performance.now() - t0
      expect(groupedMs).toBeLessThan(500)
      const outText = (groupedOut as { content?: Array<{ text?: string }> }).content?.[0]?.text ?? ''
      expect(outText).not.toContain('secret.env')
      expect(outText).not.toContain('super_secret_token_should_not_leak')
      expect(outText).toContain(safeFile)
      expect(outText).toContain('Line 6:')
    } finally {
      await ctx.fiber.dispose()
    }
  })
})
