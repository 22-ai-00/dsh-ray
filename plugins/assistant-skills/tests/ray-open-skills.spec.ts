import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import { createScope } from '@deepseek-ai/dsh-scope'
import SkillRegistry from '@deepseek-ai/dsh-skill'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { existsSync, mkdirSync, realpathSync, writeFileSync } from 'node:fs'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { createDefinition, isValidWorkflowFamily, type VerifiedWorkflowSource } from '../src/definition.ts'
import { AssistantSkillsService } from '../src/service.ts'
import { SkillStore } from '../src/store.ts'
import { listWorkflowSkillTemplates } from '../src/workflows.ts'

const cleanupPaths: string[] = []
const cleanupContexts: Context[] = []

afterEach(async () => {
  while (cleanupContexts.length > 0) {
    const ctx = cleanupContexts.pop()!
    try { await ctx.fiber.dispose() } catch { /* ignore */ }
  }
  while (cleanupPaths.length > 0) {
    await rm(cleanupPaths.pop()!, { recursive: true, force: true })
  }
})

function makeAgent(ctx: Context, workspace: string, sessionIdStr: string): Agent {
  const id = SessionId(sessionIdStr)
  const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: 1,
      isSeeded: false,
      cwd: workspace,
      agentPreset: 'primary',
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })
  const agent: Agent = {
    id,
    options: { provider: 'fixture', model: 'fixture' },
    model: { current: () => ({ provider: 'fixture', model: 'fixture' }), select: () => {} },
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
  return agent
}

describe('R1 Feature 7: Ray Home open SKILL.md discovery and SkillRegistry invalidation', () => {
  test('discovers <rayHome>/state/skills/<id>/SKILL.md via ctx.skills for Ray sessions, isolates foreign sessions, and invalidates on teaching/clone', async () => {
    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-open-skills-')))
    cleanupPaths.push(root)
    const rayHome = join(root, 'ray')
    const skillDir = join(rayHome, 'state', 'skills', 'taught-deploy')
    mkdirSync(skillDir, { recursive: true })
    writeFileSync(join(skillDir, 'SKILL.md'), [
      '---',
      'name: taught-deploy',
      'description: Safe deployment checklist from teacher Ray.',
      '---',
      '# Steps',
      '1. Check migration.',
      '',
    ].join('\n'), 'utf8')

    const ctx = new Context()
    cleanupContexts.push(ctx)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(SkillRegistry)

    const rayAgent = makeAgent(ctx, root, 'ray-owner-session')
    const foreignAgent = makeAgent(ctx, root, 'non-ray-session')

    ctx.provide('agents' as never, {
      get: (id: string) => [rayAgent, foreignAgent].find(a => a.id === id),
      list: () => [rayAgent, foreignAgent],
    } as never)

    const policy = new AssistantPolicyService(ctx, {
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
        context: { initiators: ['foreground'] },
      }],
    })
    await policy.raySelf!.whenReady()
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (sid: string) => sid === 'ray-owner-session',
      preferencePrincipalForAgent: (agent: Agent) => ({
        principalId: agent === rayAgent ? 'owner' : 'foreign',
        principalLineage: { principalRecordId: 'owner-rec', principalVersion: 1 },
        scope: { workspace: root, preset: 'primary' },
      }),
    } as never)

    const skillsService = new AssistantSkillsService(ctx, {
      databasePath: join(rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
      allowedTools: ['write'],
    })
    await new Promise(resolve => setTimeout(resolve, 10))

    const registry = ctx.get('skills') as SkillRegistry
    const raySkills = await registry.list({ scope: rayAgent, cwd: root })
    expect(raySkills.some(item => item.name === 'taught-deploy')).toBe(true)

    const loaded = await registry.get('taught-deploy', { scope: rayAgent, cwd: root })
    expect(loaded?.description).toContain('Safe deployment checklist')
    expect(loaded?.content).toContain('Check migration')

    const foreignSkills = await registry.list({ scope: foreignAgent, cwd: root })
    expect(foreignSkills.some(item => item.name === 'taught-deploy')).toBe(false)
    expect(await registry.get('taught-deploy', { scope: foreignAgent, cwd: root })).toBeUndefined()

    const inspected = skillsService.inspect(rayAgent) as Array<{ name: string }>
    expect(inspected.some(item => item.name === 'taught-deploy')).toBe(true)

    // Teaching pack updates existing open skill and triggers registry invalidation
    const packDir = join(root, 'teach-pack')
    const teacherHome = join(root, 'teacher-ray')
    const teacherCtx = new Context()
    cleanupContexts.push(teacherCtx)
    const teacherPolicy = new AssistantPolicyService(teacherCtx, {
      databasePath: join(root, 'teacher-policy.sqlite'),
      rayHome: teacherHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await teacherPolicy.raySelf!.whenReady()
    const teacherSkillDir = join(teacherHome, 'state', 'skills', 'taught-deploy')
    mkdirSync(teacherSkillDir, { recursive: true })
    writeFileSync(join(teacherSkillDir, 'skill.json'), JSON.stringify({ id: 'taught-deploy', version: '2.0.0' }))
    writeFileSync(join(teacherSkillDir, 'SKILL.md'), [
      '---',
      'name: taught-deploy',
      'description: Updated v2 deployment checklist.',
      '---',
      '# Steps v2',
      '1. Run dry-run pack check.',
      '',
    ].join('\n'), 'utf8')
    teacherPolicy.raySelf!.exportTeachingPack(packDir)

    await policy.raySelf!.importTeachingPack(packDir)
    const refreshed = await registry.get('taught-deploy', { scope: rayAgent, cwd: root })
    expect(refreshed?.description).toContain('Updated v2 deployment checklist')
    expect(refreshed?.content).toContain('Run dry-run pack check')
  })

  test('M3.1: supports open workflowFamily slugs, preserves 5 templates, syncs manifest without overwriting active=false, adopts open skills and retires DB/disk on veto', async () => {
    expect(listWorkflowSkillTemplates().map(t => t.name)).toEqual([
      'repo-ci-fix',
      'calendar-meeting-prep',
      'email-inbox-triage',
      'wiki-knowledge-synthesis',
      'dependency-config-audit',
    ])
    expect(isValidWorkflowFamily('custom-log-triage')).toBe(true)
    expect(isValidWorkflowFamily('repo-ci-fix')).toBe(true)
    expect(isValidWorkflowFamily('../escape')).toBe(false)

    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-open-skills-m31-')))
    cleanupPaths.push(root)
    const rayHome = join(root, 'ray')
    mkdirSync(join(rayHome, 'state', 'skills', 'boot-synced'), { recursive: true })
    writeFileSync(join(rayHome, 'state', 'skills', 'boot-synced', 'SKILL.md'), '---\nname: boot-synced\ndescription: synced\n---\n# Body\n', 'utf8')
    mkdirSync(join(rayHome, 'state', 'skills', 'previously-vetoed'), { recursive: true })
    writeFileSync(join(rayHome, 'state', 'skills', 'previously-vetoed', 'SKILL.md'), '---\nname: previously-vetoed\ndescription: blocked\n---\n# Body\n', 'utf8')

    const ctx = new Context()
    cleanupContexts.push(ctx)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(SkillRegistry)

    const rayAgent = makeAgent(ctx, root, 'ray-owner-session')
    ctx.provide('agents' as never, {
      get: (id: string) => (id === rayAgent.id ? rayAgent : undefined),
      list: () => [rayAgent],
    } as never)

    const policy = new AssistantPolicyService(ctx, {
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
        context: { initiators: ['foreground'] },
      }],
    })
    await policy.raySelf!.whenReady()
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (sid: string) => sid === 'ray-owner-session',
      preferencePrincipalForAgent: () => ({
        principalId: 'owner',
        principalLineage: { principalRecordId: 'owner-rec', principalVersion: 1 },
        scope: { workspace: root, preset: 'primary' },
      }),
    } as never)
    policy.raySelf!.registerCapability('skill:previously-vetoed', {
      kind: 'skill',
      version: '1.0.0',
      active: false,
      provenance: { origin: 'self' },
    })

    const skillsService = new AssistantSkillsService(ctx, {
      databasePath: join(rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
      allowedTools: ['write'],
    })
    await new Promise(resolve => setTimeout(resolve, 15))

    const capsAfterBoot = policy.raySelf!.snapshot().manifest.capabilities
    expect(capsAfterBoot['skill:boot-synced']?.active).toBe(true)
    expect(capsAfterBoot['skill:previously-vetoed']?.active).toBe(false)

    // Adopt open-ended skill via adoptOpenEndedSkill
    const adopted = await skillsService.adoptOpenEndedSkill({
      skillId: 'custom-log-triage',
      title: 'Custom Log Triage',
      description: 'Triage structured error logs cleanly.',
      markdown: '---\nname: custom-log-triage\ndescription: Triage structured error logs cleanly.\n---\n# Steps\n1. Parse error codes.\n',
      reason: 'Owner verified workflow for log triage',
      version: '1.0.0',
    })
    expect(adopted.ok).toBe(true)
    expect(adopted.skillId).toBe('custom-log-triage')
    expect(existsSync(join(rayHome, 'state', 'skills', 'custom-log-triage', 'SKILL.md'))).toBe(true)
    expect(policy.raySelf!.snapshot().manifest.capabilities['skill:custom-log-triage']?.active).toBe(true)
    const skillEntry = policy.raySelf!.readAutobiography(20).find(
      e => e.kind === 'skill-adopted' && e.targetRef === 'skill:custom-log-triage',
    )
    expect(skillEntry).toBeDefined()

    const registry = ctx.get('skills') as SkillRegistry
    expect(await registry.get('custom-log-triage', { scope: rayAgent, cwd: root })).toBeDefined()

    // Veto removes disk skill, flips manifest active=false, and invalidates catalog
    const vetoed = await policy.raySelf!.vetoByOwner({
      targetEntryId: skillEntry!.entryId,
      ownerProof: 'owner:m31:skills-test',
      reason: 'Do not keep custom-log-triage',
    })
    expect(vetoed.ok).toBe(true)
    expect(existsSync(join(rayHome, 'state', 'skills', 'custom-log-triage'))).toBe(false)
    expect(policy.raySelf!.snapshot().manifest.capabilities['skill:custom-log-triage']?.active).toBe(false)
    expect(await registry.get('custom-log-triage', { scope: rayAgent, cwd: root })).toBeUndefined()
    const autoText = await readFile(join(rayHome, 'self', 'autobiography.jsonl'), 'utf8')
    expect(autoText).toContain('skill:custom-log-triage')
  })

  test('M3.1 veto handler rejects invalid and path-traversal skill IDs without SkillRegistry invalidation or false veto', async () => {
    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-open-skills-traversal-')))
    cleanupPaths.push(root)
    const rayHome = join(root, 'ray')
    mkdirSync(join(rayHome, 'state', 'skills', 'legit-skill'), { recursive: true })
    writeFileSync(join(rayHome, 'state', 'skills', 'legit-skill', 'SKILL.md'), '---\nname: legit-skill\ndescription: valid skill\n---\n# Valid\n', 'utf8')

    const ctx = new Context()
    cleanupContexts.push(ctx)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(SkillRegistry)

    const rayAgent = makeAgent(ctx, root, 'ray-owner-session')
    ctx.provide('agents' as never, {
      get: (id: string) => (id === rayAgent.id ? rayAgent : undefined),
      list: () => [rayAgent],
    } as never)

    const policy = new AssistantPolicyService(ctx, {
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
        context: { initiators: ['foreground'] },
      }],
    })
    await policy.raySelf!.whenReady()
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (sid: string) => sid === 'ray-owner-session',
      preferencePrincipalForAgent: () => ({
        principalId: 'owner',
        principalLineage: { principalRecordId: 'owner-rec', principalVersion: 1 },
        scope: { workspace: root, preset: 'primary' },
      }),
    } as never)

    new AssistantSkillsService(ctx, {
      databasePath: join(rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
      allowedTools: ['write'],
    })
    await new Promise(resolve => setTimeout(resolve, 15))

    const registry = ctx.get('skills') as SkillRegistry
    const invalidateSpy = vi.spyOn(registry as unknown as { invalidateCache: () => void }, 'invalidateCache')
    let skillsChangeCount = 0
    ctx.on('skills/change' as never, () => {
      skillsChangeCount += 1
    })

    for (const badId of ['skill:../../kernel', 'skill:..', 'skill:foo/bar', 'skill:UPPERCASE']) {
      const res = await policy.raySelf!.vetoByOwner({
        targetCapabilityId: badId,
        ownerProof: 'owner:test',
        reason: 'traversal',
      })
      expect(res.ok).toBe(false)
      expect(res.revertedCapabilityId).toBeUndefined()
    }

    expect(invalidateSpy).not.toHaveBeenCalled()
    expect(skillsChangeCount).toBe(0)
    expect(existsSync(join(rayHome, 'kernel', 'kernel.json'))).toBe(true)
    const autoText = await readFile(join(rayHome, 'self', 'autobiography.jsonl'), 'utf8')
    expect(autoText).not.toContain('Owner 否决并停用能力')

    // Sanity check: vetoing a valid skill DOES trigger SkillRegistry invalidation
    const validRes = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'skill:legit-skill',
      ownerProof: 'owner:test',
      reason: 'valid veto',
    })
    expect(validRes.ok).toBe(true)
    expect(invalidateSpy).toHaveBeenCalled()
    expect(skillsChangeCount).toBeGreaterThan(0)
  })

  test('M3.1 veto handler cleanly vetoes digit-leading and >64-char open-ended skills without store validator errors', async () => {
    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-open-skills-digit-')))
    cleanupPaths.push(root)
    const rayHome = join(root, 'ray')

    const ctx = new Context()
    cleanupContexts.push(ctx)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(SkillRegistry)

    const rayAgent = makeAgent(ctx, root, 'ray-owner-session')
    ctx.provide('agents' as never, {
      get: (id: string) => (id === rayAgent.id ? rayAgent : undefined),
      list: () => [rayAgent],
    } as never)

    const policy = new AssistantPolicyService(ctx, {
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
        context: { initiators: ['foreground'] },
      }],
    })
    await policy.raySelf!.whenReady()
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (sid: string) => sid === 'ray-owner-session',
      preferencePrincipalForAgent: () => ({
        principalId: 'owner',
        principalLineage: { principalRecordId: 'owner-rec', principalVersion: 1 },
        scope: { workspace: root, preset: 'primary' },
      }),
    } as never)

    const skillsService = new AssistantSkillsService(ctx, {
      databasePath: join(rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
      allowedTools: ['write'],
    })
    await new Promise(resolve => setTimeout(resolve, 15))

    const registry = ctx.get('skills') as SkillRegistry
    const invalidateSpy = vi.spyOn(registry as unknown as { invalidateCache: () => void }, 'invalidateCache')
    let skillsChangeCount = 0
    ctx.on('skills/change' as never, () => {
      skillsChangeCount += 1
    })

    const adopted = await skillsService.adoptOpenEndedSkill({
      skillId: '2fa-helper',
      title: '2FA Helper',
      description: 'Valid open-ended skill starting with digit.',
      markdown: '# Steps\n1. Check TOTP.',
      reason: 'Owner needs 2FA helper',
    })
    expect(adopted.ok).toBe(true)
    expect(existsSync(join(rayHome, 'state', 'skills', '2fa-helper', 'SKILL.md'))).toBe(true)
    expect(policy.raySelf!.snapshot().manifest.capabilities['skill:2fa-helper']?.active).toBe(true)
    expect(await registry.get('2fa-helper', { scope: rayAgent, cwd: root })).toBeDefined()

    invalidateSpy.mockClear()
    skillsChangeCount = 0

    const vetoed = await policy.raySelf!.vetoByOwner({
      ownerProof: 'owner:test',
      reason: 'undo 2fa-helper',
    })
    expect(vetoed.ok).toBe(true)
    expect(vetoed.revertedCapabilityId).toBe('skill:2fa-helper')
    expect(existsSync(join(rayHome, 'state', 'skills', '2fa-helper'))).toBe(false)
    expect(policy.raySelf!.snapshot().manifest.capabilities['skill:2fa-helper']?.active).toBe(false)
    expect(invalidateSpy).toHaveBeenCalled()
    expect(skillsChangeCount).toBeGreaterThan(0)
    expect(await registry.get('2fa-helper', { scope: rayAgent, cwd: root })).toBeUndefined()

    const repeatTargeted = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'skill:2fa-helper',
      ownerProof: 'owner:test',
      reason: 'repeat undo 2fa-helper',
    })
    expect(repeatTargeted.ok).toBe(false)

    // Also verify >64-char open-ended skill veto works cleanly
    const longId = `long-open-skill-${'x'.repeat(55)}`
    const adoptedLong = await skillsService.adoptOpenEndedSkill({
      skillId: longId,
      title: 'Long Open Skill',
      description: 'Valid open-ended skill exceeding 64 chars.',
      markdown: '# Steps\n1. Run long check.',
      reason: 'Owner needs long open skill',
    })
    expect(adoptedLong.ok).toBe(true)
    const vetoLong = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: `skill:${longId}`,
      ownerProof: 'owner:test',
      reason: 'undo long open skill',
    })
    expect(vetoLong.ok).toBe(true)
    expect(existsSync(join(rayHome, 'state', 'skills', longId))).toBe(false)
    expect(policy.raySelf!.snapshot().manifest.capabilities[`skill:${longId}`]?.active).toBe(false)
  })

  test('M3.1 veto handler retires DB skill containing double dashes (foo--bar) and invalidates SkillRegistry', async () => {
    const root = realpathSync(await mkdtemp(join(tmpdir(), 'ray-open-skills-dbdash-')))
    cleanupPaths.push(root)
    const rayHome = join(root, 'ray')
    const dbPath = join(rayHome, 'state', 'assistant-skills', 'skills.sqlite')
    const scope = {
      principalId: 'owner',
      principalRecordId: 'owner-rec',
      principalVersion: 1,
      workspace: root,
      preset: 'primary',
    }
    const source: VerifiedWorkflowSource = {
      protocol: 'assistant-goals/verified-workflow-source/v1',
      scope,
      goal: {
        id: 'goal-db-veto',
        definition: { version: 1, digest: 'a'.repeat(64), objective: 'Double dash DB skill.' },
        sessionId: 'ray-owner-session',
        nativeGoalId: 'native-db-veto',
      },
      runId: 'run-db-veto',
      turn: 1,
      acceptance: {
        contractId: 'contract-db-veto',
        contractDigest: 'b'.repeat(64),
        receiptDigest: 'c'.repeat(64),
        verifiedAt: 1,
        validUntil: 2,
      },
      steps: [{ id: 'read', toolName: 'files_read', arguments: { path: join(root, 'a.txt') } }],
    }
    const seedStore = new SkillStore(dbPath)
    seedStore.save(
      scope,
      createDefinition(
        source,
        {
          name: 'foo--bar',
          description: 'DB skill containing double dash.',
          bindings: [{ name: 'path', stepId: 'read', path: '/path' }],
        },
        ['files_read'],
      ),
    )
    seedStore.close()

    const ctx = new Context()
    cleanupContexts.push(ctx)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(SkillRegistry)

    const rayAgent = makeAgent(ctx, root, 'ray-owner-session')
    ctx.provide('agents' as never, {
      get: (id: string) => (id === rayAgent.id ? rayAgent : undefined),
      list: () => [rayAgent],
    } as never)

    const policy = new AssistantPolicyService(ctx, {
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
        context: { initiators: ['foreground'] },
      }],
    })
    await policy.raySelf!.whenReady()
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (sid: string) => sid === 'ray-owner-session',
      preferencePrincipalForAgent: () => ({
        principalId: 'owner',
        principalLineage: { principalRecordId: 'owner-rec', principalVersion: 1 },
        scope: { workspace: root, preset: 'primary' },
      }),
    } as never)

    const skillsService = new AssistantSkillsService(ctx, {
      databasePath: dbPath,
      allowedTools: ['files_read'],
    })
    await new Promise(resolve => setTimeout(resolve, 15))

    const beforeInspect = skillsService.inspect(rayAgent) as Array<{ name: string }>
    expect(beforeInspect.some(item => item.name === 'foo--bar')).toBe(true)

    const registry = ctx.get('skills') as SkillRegistry
    const invalidateSpy = vi.spyOn(registry as unknown as { invalidateCache: () => void }, 'invalidateCache')
    let skillsChangeCount = 0
    ctx.on('skills/change' as never, () => {
      skillsChangeCount += 1
    })

    const vetoed = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'skill:foo--bar',
      ownerProof: 'owner:test',
      reason: 'retire foo--bar DB skill',
    })
    expect(vetoed.ok).toBe(true)
    expect(invalidateSpy).toHaveBeenCalled()
    expect(skillsChangeCount).toBeGreaterThan(0)

    const afterInspect = skillsService.inspect(rayAgent) as Array<{ name: string }>
    expect(afterInspect.some(item => item.name === 'foo--bar')).toBe(false)

    const repeat = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'skill:foo--bar',
      ownerProof: 'owner:test',
      reason: 'repeat retire foo--bar',
    })
    expect(repeat.ok).toBe(false)
  })
})
