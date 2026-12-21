import { randomUUID } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import { MemorySessionDataService, createLiveSession } from '@deepseek-ai/dsh-agent-loop-testkit'
import { ToolCallId, createUserMessage } from '@deepseek-ai/dsh-llm'
import { SESSION_FORMAT_VERSION, SessionId, SessionLogOffset } from '@deepseek-ai/dsh-session'
import { Session } from '@deepseek-ai/dsh-session-store'
import { AssistantEvaluationService } from '@dsh-ray/assistant-evaluation'
import {
  AssistantEvolutionService,
  canonicalEvolutionHostScope,
} from '@dsh-ray/assistant-evolution'
import {
  RAY_AUTOBIOGRAPHY_FILENAME,
  RAY_SELF_DIRNAME,
  type RayAutobiographyEntry,
} from '@dsh-ray/assistant-growth-contract'
import {
  type PolicyRule,
  type RayGrowthEventCategory,
} from '@dsh-ray/assistant-policy'
import {
  AssistantVerifierService,
  createVerifierAuthorities,
  type AcceptanceTask,
  type AcceptedExecution,
  type TaskAcceptanceProducer,
  type TaskAcceptanceRegistration,
} from '@dsh-ray/assistant-verifier'
import { acceptanceDigest } from '@dsh-ray/task-acceptance-contract'
import { afterEach, describe, expect, it } from 'vitest'
import {
  createRayCordisHarness,
  flattenMessagesText,
  hasToolResult,
  waitUntil,
  type RayCordisHarness,
} from './helpers/cordis-ray-harness.ts'
import { loadDshSystemPrompt, loadWorkspacePackage, readCordisPatch } from './helpers/packages.ts'
import { createRayWorkspaceTracker, type RayWorkspaceTracker } from './helpers/workspace.ts'
import type { AssistantAutomationsService } from '@dsh-ray/assistant-automations'
import type { AssistantDreamingService, DreamingConfig } from '../../plugins/assistant-dreaming/lib/index.js'
import type { AssistantGoalsService } from '../../plugins/assistant-goals/lib/index.js'
import type {
  AssistantGrowthDriverConfig,
  normalizeConfig as normalizeGrowthDriverConfig,
} from '../../plugins/assistant-growth-driver/lib/index.js'
import type { RayReflectionCadence } from '../../plugins/assistant-proactive/lib/index.js'
import type { AssistantSkillsService } from '../../plugins/assistant-skills/lib/index.js'

interface OwnerConsoleServiceLike {
  rayGrowthReport(): Promise<{
    active: boolean
    ownerService: {
      totalOwnerTasks: number
      correctionCount: number
      correctionRate: number
      repeatRequestCount: number
      repeatRequestRate: number
      verifiedPassCount: number
      totalTokens: number
      avgLatencyMs: number
      newlyRegressedCount: number
      persistentGapCount: number
    }
    proactiveValue: {
      surfacedCount: number
      acceptedCount: number
      acceptanceRate: number
      annoyedCount: number
      annoyanceRate: number
      selfCapabilityInvocations: number
    }
  }>
}

const ALL_11_TELEMETRY_CATEGORIES: readonly RayGrowthEventCategory[] = [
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
]

function buildStatefulNotePluginSource(version: string): string {
  return `
import { Service } from '@deepseek-ai/cordis'

export const name = 'ray-self-stateful-notes'

export class StatefulNotesService extends Service {
  constructor(ctx) {
    super(ctx, 'rayStatefulNotes')
    this.version = ${JSON.stringify(version)}
    this.disposed = false
    ctx.effect(() => () => {
      this.disposed = true
    })
  }

  status() {
    return { version: this.version, disposed: this.disposed }
  }
}

export default StatefulNotesService
`
}

function allowAllAgentRules(workspace: string): PolicyRule[] {
  return [
    {
      id: 'allow-agent-all',
      effect: 'allow',
      subject: { kind: 'agent', id: '*', workspace: '*' },
      actions: ['*'],
      resource: { kind: '*', id: '*' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'allow-owner-pair-issue',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:cli' },
      actions: ['pair.issue'],
      resource: { kind: 'message', id: 'pairing' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'allow-owner-external',
      effect: 'allow',
      subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' },
      actions: ['pair.confirm', 'ingest'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['external'] },
    },
    {
      id: 'allow-owner-reply-external',
      effect: 'allow',
      subject: { kind: 'agent', id: 'standard', workspace, principal: 'lark/bot-1/tenant-a/ou_owner' },
      actions: ['*'],
      resource: { kind: '*', id: '*' },
      context: { initiators: ['external'] },
    },
  ]
}

const activeHarnesses = new Set<RayCordisHarness>()
const activeTrackers = new Set<RayWorkspaceTracker>()

async function bootTrackedHarness(
  options: Parameters<typeof createRayCordisHarness>[0] = {},
): Promise<RayCordisHarness> {
  const harness = await createRayCordisHarness(options)
  activeHarnesses.add(harness)
  return harness
}

async function createTrackedWorkspace(prefix = 'ray-t1-r3-'): Promise<Awaited<ReturnType<RayWorkspaceTracker['create']>>> {
  const tracker = createRayWorkspaceTracker()
  activeTrackers.add(tracker)
  return tracker.create(prefix)
}

afterEach(async () => {
  const items = [...activeHarnesses]
  activeHarnesses.clear()
  const harnessResults = await Promise.allSettled(items.map(h => h.disposeAll()))
  const trackers = [...activeTrackers]
  activeTrackers.clear()
  const trackerResults = await Promise.allSettled(trackers.map(t => t.cleanupAll()))
  const rejected = [...harnessResults, ...trackerResults].filter(
    (r): r is PromiseRejectedResult => r.status === 'rejected',
  )
  if (rejected.length > 0) {
    throw new AggregateError(
      rejected.map(r => r.reason),
      'tier1-r3-evolution-cognition: harness cleanup failed',
    )
  }
})

describe('Tier 1 R3: Open-Ended Autonomous Evolution, Cognition & 11-Metric Telemetry', () => {
  describe('Feature 11: Open-Ended Autonomous Evolution & 1-Turn /veto', () => {
    it('T1-F11-01: assistant-skills lifts 5-family WORKFLOW_FAMILY_IDS restriction for open-ended workflowFamily', async () => {
      const skillsMod = await loadWorkspacePackage<{
        assertDefinitionProtocolFamilies: (def: {
          preconditions: string
          compensation: string
          workflowFamily?: string
        }) => void
        assertDefinitionProtocol: (def: {
          preconditions: string
          compensation: string
          workflowFamily?: string
          steps: readonly { id: string; toolName: string; arguments: unknown; dependsOn: readonly string[] }[]
        }) => void
      }>('assistant-skills')

      expect(() =>
        skillsMod.assertDefinitionProtocolFamilies({
          preconditions: 'current-owner-policy-and-fresh-goal',
          compensation: 'stop-and-report',
          workflowFamily: 'custom-open-ended-research',
        }),
      ).not.toThrow()

      expect(() =>
        skillsMod.assertDefinitionProtocol({
          preconditions: 'current-owner-policy-and-fresh-goal',
          compensation: 'stop-and-report',
          workflowFamily: 'custom-open-ended-research',
          steps: [{ id: 's1', toolName: 'read', arguments: { path: 'notes.md' }, dependsOn: [] }],
        }),
      ).not.toThrow()
    })

    it('T1-F11-02: <rayHome>/state/skills open-ended SKILL.md registers in capability manifest without closed families', async () => {
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config?: { databasePath?: string }) => AssistantSkillsService
      }>('assistant-skills')

      let skillsSvc: AssistantSkillsService | undefined
      const harness = await bootTrackedHarness({
        policy: { toolDefaultEffect: 'allow' },
        beforeAgentLoop: async boot => {
          const skillsDir = join(boot.workspace.rayHome, 'state', 'skills', 'custom-digest')
          mkdirSync(skillsDir, { recursive: true })
          writeFileSync(
            join(skillsDir, 'SKILL.md'),
            [
              '---',
              'name: custom-digest',
              'description: Open-ended skill stored directly in Ray Home state/skills',
              '---',
              '',
              '# Custom Digest',
              'Summarize open-ended notes without any closed workflowFamily cap.',
              '',
            ].join('\n'),
            'utf8',
          )
          await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
          } as never)
          skillsSvc = boot.ctx.get('assistantSkills' as never) as unknown as AssistantSkillsService
        },
      })

      expect(skillsSvc).toBeDefined()
      const raySelf = harness.policy?.raySelf
      expect(raySelf).toBeDefined()
      if (raySelf === undefined) throw new Error('expected raySelf runtime')

      const snapshot = raySelf.snapshot()
      const capKeys = Object.keys(snapshot.manifest.capabilities)
      expect(capKeys.some(key => key.includes('custom-digest'))).toBe(true)
    })

    it('T1-F11-03: assistant-growth-driver decouples plugin evolution from monorepo repository path', async () => {
      const driverMod = await loadWorkspacePackage<{
        normalizeConfig: (input?: AssistantGrowthDriverConfig) => ReturnType<typeof normalizeGrowthDriverConfig>
      }>('assistant-growth-driver')

      const patch = await readCordisPatch('assistant-growth-driver')
      expect(patch.parsed).toBeDefined()

      const normalized = driverMod.normalizeConfig({
        enabled: true,
        scope: {
          workspace: '/data00/example/workspace',
          preset: 'standard',
          principalId: 'owner-1',
          ownerRouteId: 'route-1',
        },
        pluginSourceProposals: {
          enabled: true,
          allowCreation: true,
        },
      })

      expect(normalized.pluginSourceProposals.enabled).toBe(true)
      expect(normalized.pluginSourceProposals.repository).toBeNull()
      // R3 target: plugin source evolution targets <rayHome>/plugins by default without requiring monorepo repository.
      const serialized = JSON.stringify({ normalized, patch: patch.parsed })
      expect(serialized).toMatch(/rayHome|ray-home|rayHotplug|ray_plugins/i)
    })

    it('T1-F11-04: assistant-evolution autonomous mode adopts candidates without mandatory pending pre-approval block', async () => {
      const patch = await readCordisPatch('assistant-evolution')
      expect(patch.parsed).toBeDefined()

      const ws = await createTrackedWorkspace('ray-t1-f11-04-')
      writeFileSync(join(ws.workspace, 'report.md'), 'draft report without required verification marker\n', 'utf8')
      const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' }
      const ownerConversation = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm' as const, chat: 'oc_owner' }
      const objective = 'Verify autonomous adoption without pending pre-approval block'
      const definitionDigest = acceptanceDigest({ objective })

      class GoalOutcomeAcceptanceStub implements TaskAcceptanceProducer {
        readonly generation = `t1-f11-04-goals:${randomUUID()}`
        registration: TaskAcceptanceRegistration | undefined
        proof: AcceptedExecution | null = null

        trustedAcceptanceProducerGeneration(): string {
          return this.generation
        }

        registerTaskAcceptanceSink(registration: TaskAcceptanceRegistration): () => void {
          this.registration = registration
          return () => {
            if (this.registration === registration) this.registration = undefined
          }
        }

        async inspectAcceptedExecution(): Promise<AcceptedExecution | null> {
          return this.proof
        }
      }

      const producer = new GoalOutcomeAcceptanceStub()
      const documentAuthority = Object.freeze({
        kind: 'document' as const,
        id: 'sources',
        sources: [{ id: 'source', url: 'https://example.org/source' }],
        timeoutMs: 1_000,
        maxResponseBytes: 1_024,
      })
      const authorities = createVerifierAuthorities({ authorities: [documentAuthority] })
      const scope = Object.freeze({ workspace: ws.workspace, preset: 'standard' })

      let evaluation: AssistantEvaluationService | undefined
      let evolution: AssistantEvolutionService | undefined
      let verifier: AssistantVerifierService | undefined
      let ownerInfo: { principalRecordId: string; principalVersion: number } | undefined

      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: {
          ownerRoutes: [
            {
              id: 'owner-route-1',
              conversation: ownerConversation,
              principal: ownerPrincipal,
              workspace: ws.workspace,
              agentPreset: 'standard',
              policyRef: 'owner-dm',
              minimumGeneration: 1,
            },
          ],
        },
        policy: {
          toolDefaultEffect: 'allow',
          rules: allowAllAgentRules(ws.workspace),
        },
        beforeAgentLoop: async boot => {
          boot.ctx.provide('assistantGoals' as never, producer as never)

          await boot.ctx.plugin(AssistantEvaluationService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
            projectionIntervalMs: 0,
            reconcileIntervalMs: 0,
          } as never)
          evaluation = boot.ctx.get('assistantEvaluation' as never) as unknown as AssistantEvaluationService

          await boot.ctx.plugin(AssistantEvolutionService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evolution.sqlite'),
            minSample: 2,
            adoptFailureRate: 0.5,
            reconcileIntervalMs: 0,
          } as never)
          evolution = boot.ctx.get('assistantEvolution' as never) as unknown as AssistantEvolutionService

          const challenge = boot.delivery!.issuePairing('cli', ownerPrincipal)
          const confirmed = boot.delivery!.confirmPairing({
            challengeId: challenge.challenge.id,
            principal: ownerPrincipal,
            code: challenge.code,
          })
          ownerInfo = { principalRecordId: confirmed.id, principalVersion: confirmed.version }

          await boot.ctx.plugin(AssistantVerifierService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'verifier.sqlite'),
            tickIntervalMs: 0,
            requireAcceptance: true,
            authorities: [documentAuthority],
            profiles: [
              {
                id: 't1-f11-04-profile',
                version: 1,
                scope,
                owner: ownerInfo,
                taskKind: 'goal-outcome',
                objective,
                validityMs: 600_000,
                bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                criteria: [
                  {
                    id: 'doc',
                    kind: 'document-citations',
                    authority: { id: 'sources', digest: authorities[0]!.digest },
                    artifactPath: 'report.md',
                    requiredText: ['VERIFIED_MARKER_REQUIRED'],
                    quotes: [],
                  },
                ],
              },
            ],
          } as never)
          verifier = boot.ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService
        },
      })

      expect(evaluation).toBeDefined()
      expect(evolution).toBeDefined()
      expect(verifier).toBeDefined()
      expect(ownerInfo).toBeDefined()
      if (!evaluation || !evolution || !verifier || !harness.delivery || !ownerInfo) {
        throw new Error('expected delivery, evaluation, evolution, verifier')
      }

      await new Promise<void>(resolve => setImmediate(resolve))
      await new Promise<void>(resolve => setImmediate(resolve))
      expect(producer.registration).toBeDefined()
      if (!producer.registration) throw new Error('expected verifier registration on goal producer')

      const evoScope = canonicalEvolutionHostScope(scope)

      for (const idx of [1, 2]) {
        const assessmentId = `assess-t1-f11-04-${idx}`

        const task: AcceptanceTask = {
          scope,
          owner: ownerInfo,
          objective,
          task: {
            kind: 'goal-outcome',
            ref: assessmentId,
            goal: {
              id: `goal-${assessmentId}`,
              definitionVersion: 1,
              definitionDigest,
              assessmentId,
              sessionId: `session-${assessmentId}`,
              nativeGoalId: `native-${assessmentId}`,
            },
          },
        }
        const handle = producer.registration.prepare(task)
        expect(handle).not.toBeNull()
        if (handle === null) throw new Error('expected acceptance handle')
        const at = Date.now()
        producer.proof = {
          ...handle,
          dispatchedAt: at,
          completedAt: at,
          executionRef: task.task.ref,
          status: 'succeeded',
          quiescent: true,
        }
        await producer.registration.completed(handle)
        await verifier.tick()
        await evaluation.reconcileProjections()
        await evaluation.whenProjectionIdle()

        const projected = evaluation
          .queryTasks({ scope, limit: 50 })
          .find(e => e.projection.subjectKind === 'goal-outcome' && e.projection.subjectRef === assessmentId)
        expect(projected).toBeDefined()
        if (!projected) throw new Error('expected projected evaluation row')

        evolution.projectTrustedEvaluationTaskRevision({ scope, evaluationId: projected.id })
        evolution.projectEvaluationOutcome({ scope: evoScope, evaluationId: projected.id })
      }

      await harness.delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: 'ev-t1-f11-04-bind',
        occurredAt: Date.now(),
        principal: ownerPrincipal,
        conversation: ownerConversation,
        kind: 'text',
        text: 'hello bind owner route',
      })
      await harness.delivery.tick()
      await harness.delivery.whenIdle()

      const resolvedRoute = harness.delivery.resolveOwnerRoute('owner-route-1')
      const sessionId = SessionId(resolvedRoute.binding.sessionId)
      const session =
        harness.ctx.sessions.get(sessionId)
        ?? Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
          header: {
            version: SESSION_FORMAT_VERSION,
            id: sessionId,
            createdAt: 1,
            cwd: ws.workspace,
            agentPreset: 'standard',
            isSeeded: false,
          },
          events: [],
          inheritedEventCount: SessionLogOffset(0),
          eventState: 'detached',
        }), { mode: 'create' })
      const agent = { id: 'lead', session }
      const unbindRoute = harness.delivery.bindAgentApprovalRoute(agent as never, {
        bindingId: resolvedRoute.binding.id,
      })
      try {
        const candidates = evolution.candidates(agent as never)
        const adoptCand = candidates.find(c => c.kind === 'adopt')
        expect(adoptCand).toBeDefined()
        if (!adoptCand) throw new Error('expected adopt candidate')

        const proposed = evolution.propose(agent as never, {
          mutation: {
            op: 'adopt',
            input: {
              situation: adoptCand.situation,
              guidance: 'Verify file existence before claiming completion.',
            },
          },
        })

        expect(proposed.status).not.toBe('pending')
        expect(proposed.rule?.status).toBe('active')
        const autoEntries = harness.policy?.raySelf?.readAutobiography(20) ?? []
        expect(
          autoEntries.some(e => e.summary.includes('Verify file existence') || e.kind.includes('evolution')),
        ).toBe(true)
      } finally {
        unbindRoute()
      }
    })

    it('T1-F11-05: raySelf.vetoByOwner reverts latest evolveSelfModel, appends owner-veto, and rejects empty ownerProof', async () => {
      const harness = await bootTrackedHarness({
        policy: { toolDefaultEffect: 'allow' },
      })
      const raySelf = harness.policy?.raySelf
      expect(raySelf).toBeDefined()
      if (!raySelf) throw new Error('expected raySelf')

      const beforeName = raySelf.snapshot().selfModel.name
      expect(beforeName).toBe('文鳐')

      const evolved = raySelf.evolveSelfModel({
        name: '沧溟',
        persona: '偏爱海洋意象的新人格',
        interests: [
          {
            id: 'int-t1-veto',
            topic: '分布式共识协议',
            weight: 0.85,
            lastActiveAt: Date.now(),
            source: 'conversation',
          },
        ],
        reason: '尝试更换名字和人格',
      })
      expect(evolved.selfModel.name).toBe('沧溟')
      expect(evolved.entry.previousSnapshot).toBeDefined()

      const autoPath = join(harness.workspace.rayHome, RAY_SELF_DIRNAME, RAY_AUTOBIOGRAPHY_FILENAME)
      expect(existsSync(autoPath)).toBe(true)
      const autoLinesBefore = readFileSync(autoPath, 'utf8')
        .trim()
        .split('\n')
        .map(l => JSON.parse(l) as RayAutobiographyEntry)
      expect(autoLinesBefore.some(e => e.entryId === evolved.entry.entryId && e.previousSnapshot !== undefined)).toBe(true)

      await expect(
        raySelf.vetoByOwner({ ownerProof: '   ', reason: 'invalid proof' }),
      ).rejects.toThrow()

      const vetoed = await raySelf.vetoByOwner({
        ownerProof: 'owner:t1:test',
        reason: '保留文鳐',
      })
      expect(vetoed.ok).toBe(true)
      expect(vetoed.selfModel.name).toBe('文鳐')
      expect(vetoed.autobiographyEntry.kind).toBe('owner-veto')
      expect(raySelf.snapshot().selfModel.name).toBe('文鳐')
    })

    it('T1-F11-06: rayHotplug rejects spine/kernel plugins and /veto updates hotplug.sqlite & manifest', async () => {
      const harness = await bootTrackedHarness({
        hotplug: true,
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const hotplug = harness.hotplug
      const raySelf = harness.policy?.raySelf
      expect(hotplug).toBeDefined()
      expect(raySelf).toBeDefined()
      if (!hotplug || !raySelf) throw new Error('expected hotplug and raySelf')

      const deniedSpine = await hotplug.stageAndTrialPlugin({
        slug: 'assistant-delivery',
        version: '9.9.9',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export default function apply() {}' }],
      })
      expect(deniedSpine.ok).toBe(false)
      expect(deniedSpine.reason).toContain('RAY_HOTPLUG_DENIED')

      const deniedKernel = await hotplug.stageAndTrialPlugin({
        slug: 'kernel-toucher',
        version: '0.1.0',
        kind: 'service',
        files: [
          {
            path: 'index.mjs',
            content: `export default function apply() { return ${JSON.stringify(join(harness.workspace.rayHome, 'kernel', 'kernel.json'))} }`,
          },
        ],
      })
      expect(deniedKernel.ok).toBe(false)
      expect(deniedKernel.reason).toContain('RAY_KERNEL_WRITE_DENIED')

      const trialV1 = await hotplug.stageAndTrialPlugin({
        slug: 'stateful-notes',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: buildStatefulNotePluginSource('1.0.0') }],
        reason: 'T1 hotplug stateful notes v1',
      })
      expect(trialV1.ok).toBe(true)

      const promoted = await hotplug.promotePluginLive({
        slug: 'stateful-notes',
        version: '1.0.0',
        reason: 'T1 promote v1',
      })
      expect(promoted.ok).toBe(true)
      expect(promoted.promoted).toBe(true)
      expect(harness.ctx.get('rayStatefulNotes' as never, false)).toBeDefined()

      const vetoed = await raySelf.vetoByOwner({
        targetCapabilityId: 'plugin:stateful-notes',
        reason: '测试 1 轮否决卸载插件',
        ownerProof: 'owner:t1:hotplug-veto',
      })
      expect(vetoed.ok).toBe(true)
      expect(harness.ctx.get('rayStatefulNotes' as never, false)).toBeUndefined()
      expect(raySelf.snapshot().manifest.capabilities['plugin:stateful-notes']?.active).toBe(false)

      const db = new DatabaseSync(join(harness.workspace.rayHome, 'plugins', 'hotplug.sqlite'), { readOnly: true })
      try {
        const rows = db
          .prepare('SELECT status FROM ray_hotplug_revisions WHERE slug = ? ORDER BY created_at DESC')
          .all('stateful-notes') as Array<{ status: string }>
        expect(rows[0]?.status).toBe('rolled_back')
      } finally {
        db.close()
      }
    })
  })

  describe('Feature 12: 4-Level Reflection Scheduler', () => {
    it('T1-F12-01: all 4 reflection cadences persist JSONL, ideas.sqlite ray_reflections, and autobiography', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      const raySelf = harness.policy?.raySelf
      expect(proactive).toBeDefined()
      expect(raySelf).toBeDefined()
      if (!proactive || !raySelf) throw new Error('expected proactive and raySelf')

      const cadences: readonly RayReflectionCadence[] = [
        'aftertaste',
        'daily-diary',
        'weekly-review',
        'stage-review',
      ]

      for (const cadence of cadences) {
        const res = proactive.rayRunReflection(cadence, { tokens: 120 })
        expect(res?.ok).toBe(true)
        const jsonlPath = join(harness.workspace.rayHome, 'reflections', `${cadence}.jsonl`)
        expect(existsSync(jsonlPath)).toBe(true)
        const lines = readFileSync(jsonlPath, 'utf8').trim().split('\n')
        expect(lines.length).toBeGreaterThanOrEqual(1)
      }

      const db = new DatabaseSync(join(harness.workspace.rayHome, 'ideas', 'ideas.sqlite'), { readOnly: true })
      try {
        const rows = db
          .prepare('SELECT cadence FROM ray_reflections')
          .all() as Array<{ cadence: string }>
        expect(rows).toHaveLength(4)
        for (const cadence of cadences) {
          expect(rows.some(r => r.cadence === cadence)).toBe(true)
        }
      } finally {
        db.close()
      }

      const reflEntries = raySelf.readAutobiography(20).filter(e => e.kind === 'reflection')
      expect(reflEntries.length).toBeGreaterThanOrEqual(4)
    })

    it('T1-F12-02: stage-review bounds active stageGoals to [2, 4] and preserves ideals', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      const raySelf = harness.policy?.raySelf
      expect(proactive).toBeDefined()
      expect(raySelf).toBeDefined()
      if (!proactive || !raySelf) throw new Error('expected proactive and raySelf')

      const initialIdeals = raySelf.snapshot().selfModel.ideals
      const nowTs = Date.now()
      const fourGoals = Array.from({ length: 4 }, (_, idx) => ({
        id: `goal-bva-${idx + 1}`,
        title: `阶段目标 ${idx + 1}`,
        completionCriteria: `完成指标 ${idx + 1}`,
        targetHorizonDays: 7,
        status: 'active' as const,
        createdAt: nowTs - (4 - idx) * 1000,
        updatedAt: nowTs - (4 - idx) * 1000,
      }))
      raySelf.evolveSelfModel({
        stageGoals: fourGoals,
        reason: '注入 4 个活跃阶段目标测试上下界收敛',
      })

      // Complete 3 goals (would leave 1 active) -> stage-review must replenish to [2, 4]
      const res1 = proactive.rayRunReflection('stage-review', {
        tokens: 100,
        completedGoalIds: ['goal-bva-1', 'goal-bva-2'],
        invalidatedGoalIds: ['goal-bva-3'],
      })
      expect(res1?.ok).toBe(true)
      const activeAfterFirst = raySelf.snapshot().selfModel.stageGoals.filter(g => g.status === 'active')
      expect(activeAfterFirst.length).toBeGreaterThanOrEqual(2)
      expect(activeAfterFirst.length).toBeLessThanOrEqual(4)
      expect(raySelf.snapshot().selfModel.ideals).toEqual(initialIdeals)

      // Supply 4 extra newStageGoals -> stage-review caps active goals at <= 4
      const extraGoals = Array.from({ length: 4 }, (_, idx) => ({
        id: `goal-extra-${idx + 1}`,
        title: `新增阶段目标 ${idx + 1}`,
        completionCriteria: `新指标 ${idx + 1}`,
        targetHorizonDays: 14,
        status: 'active' as const,
        createdAt: nowTs + idx,
        updatedAt: nowTs + idx,
      }))
      const res2 = proactive.rayRunReflection('stage-review', {
        tokens: 100,
        newStageGoals: extraGoals,
      })
      expect(res2?.ok).toBe(true)
      const activeAfterCap = raySelf.snapshot().selfModel.stageGoals.filter(g => g.status === 'active')
      expect(activeAfterCap.length).toBeGreaterThanOrEqual(2)
      expect(activeAfterCap.length).toBeLessThanOrEqual(4)
      expect(raySelf.snapshot().selfModel.ideals).toEqual(initialIdeals)
    })

    it('T1-F12-03: aftertaste decays >7-day stale interests (0.1 floor prune) while preserving fresh ones and seeding topics', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      const raySelf = harness.policy?.raySelf
      expect(proactive).toBeDefined()
      expect(raySelf).toBeDefined()
      if (!proactive || !raySelf) throw new Error('expected proactive and raySelf')

      const now = Date.now()
      raySelf.evolveSelfModel({
        interests: [
          {
            id: 'int-stale-mid',
            topic: '陈旧中等权重主题',
            weight: 0.5,
            lastActiveAt: now - 8 * 86_400_000,
            source: 'conversation',
          },
          {
            id: 'int-stale-floor',
            topic: '陈旧临界淘汰主题',
            weight: 0.101,
            lastActiveAt: now - 10 * 86_400_000,
            source: 'conversation',
          },
          {
            id: 'int-fresh',
            topic: '近期活跃核心主题',
            weight: 0.8,
            lastActiveAt: now - 1_000,
            source: 'conversation',
          },
        ],
        reason: '初始化兴趣衰减测试样本',
      })

      const res = proactive.rayRunReflection('aftertaste', {
        tokens: 100,
        nowMs: now,
        seedTopics: ['图数据库索引'],
      })
      expect(res?.ok).toBe(true)

      const updatedInterests = raySelf.snapshot().selfModel.interests
      const staleMid = updatedInterests.find(i => i.id === 'int-stale-mid')
      expect(staleMid).toBeDefined()
      expect(staleMid?.weight).toBeLessThan(0.5)
      expect(staleMid?.weight).toBeCloseTo(0.475, 4)

      const staleFloor = updatedInterests.find(i => i.id === 'int-stale-floor')
      expect(staleFloor).toBeUndefined()

      const fresh = updatedInterests.find(i => i.id === 'int-fresh')
      expect(fresh?.weight).toBe(0.8)

      expect(updatedInterests.some(i => i.topic === '图数据库索引')).toBe(true)
      const ideas = proactive.rayListIdeas({ limit: 20 })
      expect(ideas.some(i => i.topic === '图数据库索引' && i.source === 'reflection')).toBe(true)
    })

    it('T1-F12-04: free-lane windDown (>=85% free allowance) and exhausted free energy skip reflections while heavy owner load leaves free lane and owner budget intact', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      const raySelf = harness.policy?.raySelf
      expect(proactive).toBeDefined()
      expect(raySelf).toBeDefined()
      if (!proactive || !raySelf) throw new Error('expected proactive and raySelf')

      const proposal = raySelf.proposeKernelChange({
        section: 'energy',
        summary: 'T1 将每日能量上限调低至 10000，自由精力 20%',
        patch: { dailyTokenCap: 10_000, freeEnergyRatioBp: 2_000 },
        reason: '能量边界测试',
      })
      raySelf.applyOwnerKernelDecision(proposal.proposalId, 'approved', 'owner:t1:energy-bva')

      // Part A: Heavy owner load (> dailyTokenCap) leaves freeAllowanceTokens/freeRemainingTokens intact and windDown=false
      raySelf.energy.consumeOwnerEnergy(25_000, 'test:owner-heavy')
      const afterOwnerSnap = raySelf.energySnapshot()
      expect(afterOwnerSnap.windDown).toBe(false)
      expect(afterOwnerSnap.freeAllowanceTokens).toBe(2_000)
      expect(afterOwnerSnap.freeRemainingTokens).toBe(2_000)

      // Part B: Free energy exhausted while free usage < 85% windDown (1500 < 1700)
      const free1 = raySelf.tryConsumeFreeEnergy(1_500, 'test:free-drain')
      expect(free1.ok).toBe(true)
      expect(raySelf.energySnapshot().windDown).toBe(false)
      const skippedExhausted = proactive.rayRunReflection('aftertaste', { tokens: 600 })
      expect(skippedExhausted?.ok).toBe(false)
      expect(skippedExhausted?.skipped).toBe(true)
      expect(skippedExhausted?.reason).toBe('free-energy-exhausted')

      // Part C: Free usage crosses 85% free-lane windDown (1500 + 200 = 1700) -> windDown skips reflection, owner still allowed
      const free2 = raySelf.tryConsumeFreeEnergy(200, 'test:free-winddown')
      expect(free2.ok).toBe(true)
      expect(raySelf.energySnapshot().windDown).toBe(true)
      expect(raySelf.energy.checkOwnerEnergyBudget(1_000).allowed).toBe(true)

      const skippedWindDown = proactive.rayRunReflection('daily-diary', { tokens: 50 })
      expect(skippedWindDown?.ok).toBe(false)
      expect(skippedWindDown?.skipped).toBe(true)
      expect(skippedWindDown?.reason).toBe('daily-energy-wind-down')
    })

    it('T1-F12-05: automatic post-turn aftertaste hook and real LLM invocation in reflections', async () => {
      const ws = await createTrackedWorkspace('ray-t1-f12-05-')
      const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' }
      const ownerConversation = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm' as const, chat: 'oc_owner' }
      let chatCalls = 0
      const reflectionPrompts: string[] = []
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        proactive: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: allowAllAgentRules(ws.workspace),
        },
        llmStream: async function* (options) {
          const text = flattenMessagesText(options.messages)
          const nonSystemText = flattenMessagesText(options.messages.filter(m => m.role !== 'system'))
          const strippedText = text.replaceAll(
            '从日常协作与反思中沉淀可复用技能与热插拔插件，并诚实接受检验与回滚。',
            '',
          )
          const isReflectionPrompt =
            strippedText.includes('aftertaste') ||
            strippedText.includes('daily-diary') ||
            strippedText.includes('weekly-review') ||
            strippedText.includes('stage-review') ||
            strippedText.includes('事后回味') ||
            strippedText.includes('每日日记') ||
            strippedText.includes('reflection') ||
            strippedText.includes('反思') ||
            nonSystemText.includes('reflection') ||
            nonSystemText.includes('反思')
          if (isReflectionPrompt) {
            reflectionPrompts.push(text)
          } else {
            chatCalls += 1
          }
          const reply = isReflectionPrompt
            ? 'Model reflection synthesis: identified recurring SQLite checkpoint opportunity.'
            : 'SQLite WAL checkpoint analysis complete.'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: reply }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
          yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 15, totalTokens: 35 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })

      const proactive = harness.proactive
      const delivery = harness.delivery
      expect(proactive).toBeDefined()
      expect(delivery).toBeDefined()
      if (!proactive || !delivery) throw new Error('expected proactive and delivery')

      const challenge = delivery.issuePairing('cli', ownerPrincipal)
      delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: ownerPrincipal,
        code: challenge.code,
      })

      await delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: 'ev-t1-f12-05-turn-1',
        occurredAt: Date.now(),
        principal: ownerPrincipal,
        conversation: ownerConversation,
        kind: 'text',
        text: '帮我分析一下 SQLite WAL 写入性能',
      })
      await delivery.tick()
      await delivery.whenIdle()

      // Also run daily-diary explicitly
      const diaryRes = await Promise.resolve(proactive.rayRunReflection('daily-diary', { tokens: 200 }))
      expect(diaryRes?.ok).toBe(true)

      await waitUntil(
        'post-turn-aftertaste-and-llm-reflection',
        () => {
          const reflections = proactive.rayCognitiveSummary()?.recentReflections ?? []
          return (
            chatCalls === 1 &&
            reflections.some(r => r.cadence === 'aftertaste') &&
            reflections.some(r => r.cadence === 'daily-diary') &&
            reflectionPrompts.length >= 2
          )
        },
        () => JSON.stringify({
          chatCalls,
          reflectionPromptsCount: reflectionPrompts.length,
          cadences: (proactive.rayCognitiveSummary()?.recentReflections ?? []).map(r => r.cadence),
        }),
        1_500,
      )
    })
  })

  describe('Feature 13: 4-Way Idea Pool & Real silent_explore', () => {
    it('T1-F13-01: tier classification BVA (hold, silent_explore, natural_mention, propose_work) and external-effect gate', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      const cog = proactive?.rayCognitiveRuntime()
      expect(proactive).toBeDefined()
      expect(cog).toBeDefined()
      if (!proactive || !cog) throw new Error('expected proactive and rayCognitiveRuntime')

      // combinedScore = interest * 0.45 + ownerValue * 0.55
      const holdRes = proactive.rayIngestIdea({
        ideaId: 'bva-hold',
        source: 'event',
        title: 'BVA hold',
        summary: 'below 0.42',
        interestHint: 0.2,
        ownerValueHint: 0.2,
        autoExplore: false,
      })
      expect(holdRes?.idea.tier).toBe('hold')

      const silentRes = proactive.rayIngestIdea({
        ideaId: 'bva-silent',
        source: 'dreaming',
        title: 'BVA silent_explore',
        summary: 'between 0.42 and 0.62',
        interestHint: 0.5,
        ownerValueHint: 0.5,
        autoExplore: false,
      })
      expect(silentRes?.idea.tier).toBe('silent_explore')

      const mentionRes = proactive.rayIngestIdea({
        ideaId: 'bva-mention',
        source: 'conversation',
        title: 'BVA natural_mention',
        summary: 'between 0.62 and 0.76',
        interestHint: 0.68,
        ownerValueHint: 0.68,
        autoExplore: false,
      })
      expect(mentionRes?.idea.tier).toBe('natural_mention')

      const highInternalRes = proactive.rayIngestIdea({
        ideaId: 'bva-high-internal',
        source: 'web-learning',
        title: 'BVA high internal score',
        summary: 'high score without external effect stays natural_mention',
        interestHint: 0.85,
        ownerValueHint: 0.85,
        autoExplore: false,
      })
      expect(highInternalRes?.idea.tier).toBe('natural_mention')

      const proposeRes = proactive.rayIngestIdea({
        ideaId: 'bva-propose',
        source: 'web-learning',
        title: 'BVA propose_work',
        summary: 'above 0.76 with external effect',
        interestHint: 0.85,
        ownerValueHint: 0.85,
        requiresExternalEffect: true,
        autoExplore: false,
      })
      expect(proposeRes?.idea.tier).toBe('propose_work')

      const extRes = proactive.rayIngestIdea({
        ideaId: 'bva-external',
        source: 'dreaming',
        title: 'External Git Push',
        summary: 'requires external effect even with low scores',
        interestHint: 0.1,
        ownerValueHint: 0.1,
        requiresExternalEffect: true,
        autoExplore: false,
      })
      expect(extRes?.idea.tier).toBe('propose_work')
      expect(cog.exploreIdea('bva-external').reason).toBe('external-effect-requires-owner-approval')
      expect(proactive.raySurfaceNaturalMention('External Git Push', 'bva-external')?.reason).toBe(
        'propose-work-requires-explicit-owner-consent',
      )
    })

    it('T1-F13-02: dailyNaturalMentionCap=3 enforces daily limit and omits ray:proactive-mentions prompt once exhausted', async () => {
      const promptMod = await loadDshSystemPrompt<{
        renderContextSections: (assembly: unknown) => readonly { text: string }[]
      }>()
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      expect(proactive).toBeDefined()
      if (!proactive) throw new Error('expected proactive')

      for (let i = 1; i <= 4; i++) {
        proactive.rayIngestIdea({
          ideaId: `mention-cap-${i}`,
          source: 'conversation',
          title: `SQLite 并发锁优化点 ${i}`,
          summary: `关于 SQLite 并发锁 的联想建议 #${i}`,
          topic: 'SQLite 并发锁',
          interestHint: 0.65,
          ownerValueHint: 0.65,
          autoExplore: false,
        })
      }

      for (let i = 1; i <= 3; i++) {
        const res = proactive.raySurfaceNaturalMention('SQLite 并发锁', `mention-cap-${i}`)
        expect(res?.surfaced).toBe(true)
        expect(res?.remainingToday).toBe(3 - i)
      }

      const fourth = proactive.raySurfaceNaturalMention('SQLite 并发锁', 'mention-cap-4')
      expect(fourth?.surfaced).toBe(false)
      expect(fourth?.reason).toBe('daily-mention-cap-reached')
      expect(fourth?.remainingToday).toBe(0)

      const session = await createLiveSession(harness.ctx, {
        id: SessionId('t1-f13-02-sess'),
        meta: { cwd: harness.workspace.workspace, agentPreset: 'standard' },
      })
      ;(session as unknown as { append: (t: string, d: unknown, o?: unknown) => void }).append(
        'user/message',
        createUserMessage({
          content: [{ type: 'text', text: '排查一下 SQLite 并发锁问题' }],
          source: { kind: 'user' } as never,
        }),
        { surfaceOp: 'append' },
      )
      const fakeAgent = {
        id: 'lead',
        session,
        options: { provider: 'mock', model: 'ray-fast' },
        model: { current: () => ({ provider: 'mock', model: 'ray-fast' }) },
      }
      const assembled = await harness.ctx.systemPrompt.assemble({
        scope: fakeAgent as never,
        agent: fakeAgent as never,
        modelSelection: { provider: 'mock', model: 'ray-fast' },
      } as never)
      const rendered = promptMod.renderContextSections(assembled).map(s => s.text).join('\n')
      expect(rendered).not.toContain('可顺口提及的联想点子')
      expect(proactive.rayCognitiveRuntime()!.renderNaturalMentionsContext(fakeAgent as never)).toBe('')
    })

    it('T1-F13-03: owner reaction closed-loop tuning clamps bounds and persists tuning.json', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      expect(proactive).toBeDefined()
      if (!proactive) throw new Error('expected proactive')

      for (let i = 0; i < 12; i++) {
        const id = `annoy-${i}`
        proactive.rayIngestIdea({
          ideaId: id,
          source: 'conversation',
          title: `打扰测试 ${i}`,
          summary: '测试上界收敛',
          topic: '打扰测试',
          ownerValueHint: 0.65,
          autoExplore: false,
        })
        const res = proactive.rayRecordIdeaReaction(id, 'annoyed')
        expect(res?.tuning.naturalMentionThreshold).toBeLessThanOrEqual(0.92)
        expect(res?.tuning.dailyNaturalMentionCap).toBeGreaterThanOrEqual(1)
      }

      for (let i = 0; i < 20; i++) {
        const id = `accept-${i}`
        proactive.rayIngestIdea({
          ideaId: id,
          source: 'conversation',
          title: `接受测试 ${i}`,
          summary: '测试下界收敛',
          topic: '接受测试',
          ownerValueHint: 0.65,
          autoExplore: false,
        })
        const res = proactive.rayRecordIdeaReaction(id, 'accepted')
        expect(res?.tuning.naturalMentionThreshold).toBeGreaterThanOrEqual(0.3)
      }

      const tuningPath = join(harness.workspace.rayHome, 'ideas', 'tuning.json')
      expect(existsSync(tuningPath)).toBe(true)
      const persisted = JSON.parse(readFileSync(tuningPath, 'utf8')) as {
        naturalMentionThreshold: number
        dailyNaturalMentionCap: number
      }
      expect(persisted.naturalMentionThreshold).toBeGreaterThanOrEqual(0.3)
      expect(persisted.naturalMentionThreshold).toBeLessThanOrEqual(0.92)
      expect(persisted.dailyNaturalMentionCap).toBeGreaterThanOrEqual(1)
    })

    it('T1-F13-04: ray_candidate_outcomes enforces 200-entry retention cap in ideas.sqlite', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const proactive = harness.proactive
      expect(proactive).toBeDefined()
      if (!proactive) throw new Error('expected proactive')

      proactive.rayRecordCandidateOutcome({
        candidateId: 'cand-001',
        kind: 'skill',
        rootCause: 'cause-1',
        predictedImpact: 'impact-1',
        observedOutcome: 'outcome-1',
        supplier: 'mock/ray-fast',
        disposition: 'adopted',
      })
      await new Promise((resolve) => setTimeout(resolve, 5))

      for (let i = 2; i <= 205; i++) {
        proactive.rayRecordCandidateOutcome({
          candidateId: `cand-${String(i).padStart(3, '0')}`,
          kind: 'skill',
          rootCause: `cause-${i}`,
          predictedImpact: `impact-${i}`,
          observedOutcome: `outcome-${i}`,
          supplier: 'mock/ray-fast',
          disposition: 'adopted',
        })
      }

      const db = new DatabaseSync(join(harness.workspace.rayHome, 'ideas', 'ideas.sqlite'), { readOnly: true })
      try {
        const countRow = db
          .prepare('SELECT COUNT(*) as cnt FROM ray_candidate_outcomes')
          .get() as { cnt: number }
        expect(countRow.cnt).toBe(200)

        const oldest = db
          .prepare('SELECT candidate_id FROM ray_candidate_outcomes WHERE candidate_id = ?')
          .get('cand-001') as { candidate_id: string } | undefined
        expect(oldest).toBeUndefined()

        const newest = db
          .prepare('SELECT candidate_id FROM ray_candidate_outcomes WHERE candidate_id = ?')
          .get('cand-205') as { candidate_id: string } | undefined
        expect(newest?.candidate_id).toBe('cand-205')
      } finally {
        db.close()
      }
    })

    it('T1-F13-05: assistant-dreaming cordis.patch.yml and service defaults activate out of the box without manual pre-seeding', async () => {
      const dreamingMod = await loadWorkspacePackage<{
        AssistantDreamingService: new (ctx: Context, config?: DreamingConfig) => AssistantDreamingService
      }>('assistant-dreaming')
      const goalsMod = await loadWorkspacePackage<{
        AssistantGoalsService: new (ctx: Context, config?: { databasePath?: string }) => AssistantGoalsService
      }>('assistant-goals')
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config?: { databasePath?: string }) => AssistantSkillsService
      }>('assistant-skills')
      const automationsMod = await loadWorkspacePackage<{
        AssistantAutomationsService: new (
          ctx: Context,
          config?: { databasePath?: string; schedulerEnabled?: boolean },
        ) => AssistantAutomationsService
      }>('assistant-automations')

      const patch = await readCordisPatch('assistant-dreaming')
      expect(patch.parsed).toBeDefined()

      let dreaming: AssistantDreamingService | undefined
      await bootTrackedHarness({
        delivery: true,
        policy: { toolDefaultEffect: 'allow' },
        beforeAgentLoop: async boot => {
          await boot.ctx.plugin(AssistantEvaluationService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
            projectionIntervalMs: 0,
            reconcileIntervalMs: 0,
          } as never)
          await boot.ctx.plugin(automationsMod.AssistantAutomationsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'automations.sqlite'),
            schedulerEnabled: false,
          } as never)
          await boot.ctx.plugin(goalsMod.AssistantGoalsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'goals.sqlite'),
          } as never)
          await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'skills.sqlite'),
          } as never)
          await boot.ctx.plugin(dreamingMod.AssistantDreamingService as never, {} as never)
          dreaming = boot.ctx.get('assistantDreaming' as never) as unknown as AssistantDreamingService
        },
      })

      expect(dreaming).toBeDefined()
      if (!dreaming) throw new Error('expected assistantDreaming service')
      const health = dreaming.health()
      expect(health.enabled).toBe(true)
      expect(health.scheduler).not.toBe('dormant')
    })

    it('T1-F13-06: silent_explore executes real LLM/sandbox exploration instead of static placeholder note', async () => {
      let llmCalled = 0
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
        llmStream: async function* () {
          llmCalled += 1
          const text = 'LLM silent_explore output: benchmarked WAL checkpoint intervals safely.'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 15, outputTokens: 15, totalTokens: 30 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })
      const proactive = harness.proactive
      expect(proactive).toBeDefined()
      if (!proactive) throw new Error('expected proactive')

      const ingested = proactive.rayIngestIdea({
        ideaId: 'real-silent-explore-1',
        source: 'dreaming',
        title: 'Investigate WAL checkpoint tuning',
        summary: 'Compare synchronous NORMAL vs FULL on local SQLite throughput',
        internalOnly: true,
        autoExplore: true,
      })

      expect(ingested?.idea.tier).toBe('silent_explore')
      await waitUntil(
        'silent-explore-llm-call',
        () => {
          const item = proactive.rayListIdeas({ limit: 10 }).find(i => i.ideaId === 'real-silent-explore-1')
          return llmCalled >= 1 && (item?.explorationNote?.includes('benchmarked WAL checkpoint intervals safely') ?? false)
        },
        () => JSON.stringify({ llmCalled, note: proactive.rayListIdeas({ limit: 10 }).find(i => i.ideaId === 'real-silent-explore-1') }),
        1_500,
      )

      const updated = proactive.rayListIdeas({ limit: 10 }).find(i => i.ideaId === 'real-silent-explore-1')
      expect(updated?.status).toBe('explored')
      expect(updated?.explorationNote).toContain('benchmarked WAL checkpoint intervals safely')
      expect(updated?.explorationNote).not.toContain('自由精力静默探索（消耗 300 tokens，零打扰）：已完成')
    })
  })

  describe('Feature 14: Full 11-Metric Kernel Growth Telemetry', () => {
    it('T1-F14-01: all 11 RayGrowthEventCategory events persist to energy.sqlite and aggregate in growthReport()', async () => {
      const harness = await bootTrackedHarness({
        policy: { toolDefaultEffect: 'allow' },
      })
      const raySelf = harness.policy?.raySelf
      expect(raySelf).toBeDefined()
      if (!raySelf) throw new Error('expected raySelf')

      for (const category of ALL_11_TELEMETRY_CATEGORIES) {
        const value = category === 'latency-ms' ? 250 : 1
        raySelf.recordGrowthEvent({
          category,
          metricKey: `t1-${category}`,
          value,
          subjectId: `subj-${category}`,
        })
      }

      const report = raySelf.growthReport()
      expect(report.ownerService.totalOwnerTasks).toBe(1)
      expect(report.ownerService.correctionCount).toBe(1)
      expect(report.ownerService.correctionRate).toBe(1)
      expect(report.ownerService.repeatRequestCount).toBe(1)
      expect(report.ownerService.repeatRequestRate).toBe(1)
      expect(report.ownerService.verifiedPassCount).toBe(1)
      expect(report.ownerService.avgLatencyMs).toBe(250)
      expect(report.ownerService.newlyRegressedCount).toBe(1)
      expect(report.ownerService.persistentGapCount).toBe(1)
      expect(report.proactiveValue.surfacedCount).toBe(1)
      expect(report.proactiveValue.acceptedCount).toBe(1)
      expect(report.proactiveValue.acceptanceRate).toBe(1)
      expect(report.proactiveValue.annoyedCount).toBe(1)
      expect(report.proactiveValue.annoyanceRate).toBe(1)
      expect(report.proactiveValue.selfCapabilityInvocations).toBe(1)

      const db = new DatabaseSync(join(harness.workspace.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
      try {
        const rows = db
          .prepare('SELECT DISTINCT category FROM ray_growth_events')
          .all() as Array<{ category: string }>
        expect(rows).toHaveLength(11)
        for (const category of ALL_11_TELEMETRY_CATEGORIES) {
          expect(rows.some(r => r.category === category)).toBe(true)
        }
      } finally {
        db.close()
      }
    })

    it('T1-F14-02: selfGoals.trustLevel is locked to low-self-reported and latency-ms computes arithmetic mean', async () => {
      const harness = await bootTrackedHarness({
        policy: { toolDefaultEffect: 'allow' },
      })
      const raySelf = harness.policy?.raySelf
      expect(raySelf).toBeDefined()
      if (!raySelf) throw new Error('expected raySelf')

      for (const [idx, ms] of [100, 200, 300].entries()) {
        raySelf.recordGrowthEvent({
          category: 'latency-ms',
          metricKey: `lat-${idx}`,
          value: ms,
        })
      }

      const nowGoal = Date.now()
      raySelf.evolveSelfModel({
        stageGoals: [
          {
            id: 'goal-self-claimed',
            title: '自评目标',
            completionCriteria: '自称完成',
            targetHorizonDays: 7,
            status: 'completed',
            createdAt: nowGoal,
            updatedAt: nowGoal,
          },
          {
            id: 'goal-active-1',
            title: '阶段目标一',
            completionCriteria: '保持可验证交付',
            targetHorizonDays: 7,
            status: 'active',
            createdAt: nowGoal,
            updatedAt: nowGoal,
          },
          {
            id: 'goal-active-2',
            title: '阶段目标二',
            completionCriteria: '降低重复追问',
            targetHorizonDays: 14,
            status: 'active',
            createdAt: nowGoal,
            updatedAt: nowGoal,
          },
        ],
        ideals: [
          {
            id: 'ideal-test',
            title: '长期可靠协作',
            narrative: '始终以客观结果为准',
            createdAt: nowGoal,
            updatedAt: nowGoal,
          },
        ],
        reason: '自评目标演化不应抬升客观指标',
      })

      const report = raySelf.growthReport()
      expect(report.ownerService.avgLatencyMs).toBe(200)
      expect(report.selfGoals.trustLevel).toBe('low-self-reported')
      expect(report.ownerService.verifiedPassCount).toBe(0)
    })

    it('T1-F14-03: ownerConsole.rayGrowthReport() and delivery.raySelfRuntime().growthReport() match kernel ledger', async () => {
      const harness = await bootTrackedHarness({
        delivery: true,
        proactive: true,
        ownerConsole: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      const raySelf = harness.policy?.raySelf
      const deliveryRuntime = harness.delivery?.raySelfRuntime()
      const consoleSvc = harness.ownerConsole as unknown as OwnerConsoleServiceLike | undefined
      expect(raySelf).toBeDefined()
      expect(deliveryRuntime?.growthReport).toBeDefined()
      expect(consoleSvc?.rayGrowthReport).toBeDefined()
      if (!raySelf || !deliveryRuntime?.growthReport || !consoleSvc) {
        throw new Error('expected raySelf, deliveryRuntime, ownerConsole')
      }

      raySelf.recordGrowthEvent({ category: 'owner-task', metricKey: 't1-sync-task', value: 4 })
      raySelf.recordGrowthEvent({ category: 'verified-pass', metricKey: 't1-sync-pass', value: 3 })
      raySelf.recordGrowthEvent({ category: 'proactive-surfaced', metricKey: 't1-sync-surf', value: 2 })
      raySelf.recordGrowthEvent({ category: 'proactive-accepted', metricKey: 't1-sync-acc', value: 1 })
      raySelf.recordGrowthEvent({ category: 'capability-invocation', metricKey: 't1-sync-cap', value: 5 })

      const kernelReport = raySelf.growthReport()
      const deliveryReport = deliveryRuntime.growthReport()
      const consoleReport = await consoleSvc.rayGrowthReport()

      expect(deliveryReport.ownerService).toEqual(kernelReport.ownerService)
      expect(deliveryReport.proactiveValue).toEqual(kernelReport.proactiveValue)
      expect(consoleReport.active).toBe(true)
      expect(consoleReport.ownerService).toMatchObject({
        totalOwnerTasks: kernelReport.ownerService.totalOwnerTasks,
        correctionCount: kernelReport.ownerService.correctionCount,
        correctionRate: kernelReport.ownerService.correctionRate,
        repeatRequestCount: kernelReport.ownerService.repeatRequestCount,
        repeatRequestRate: kernelReport.ownerService.repeatRequestRate,
        verifiedPassCount: kernelReport.ownerService.verifiedPassCount,
        totalTokens: kernelReport.ownerService.totalTokens,
        avgLatencyMs: kernelReport.ownerService.avgLatencyMs,
        newlyRegressedCount: kernelReport.ownerService.newlyRegressedCount,
        persistentGapCount: kernelReport.ownerService.persistentGapCount,
      })
      expect(consoleReport.proactiveValue).toEqual(kernelReport.proactiveValue)
    })

    it('T1-F14-04: zero-denominator empty-ledger BVA returns finite zero rates without NaN', async () => {
      const harness = await bootTrackedHarness({
        policy: { toolDefaultEffect: 'allow' },
      })
      const raySelf = harness.policy?.raySelf
      expect(raySelf).toBeDefined()
      if (!raySelf) throw new Error('expected raySelf')

      const report = raySelf.growthReport()
      expect(report.ownerService.totalOwnerTasks).toBe(0)
      expect(report.ownerService.correctionRate).toBe(0)
      expect(report.ownerService.repeatRequestRate).toBe(0)
      expect(report.ownerService.avgLatencyMs).toBe(0)
      expect(report.proactiveValue.surfacedCount).toBe(0)
      expect(report.proactiveValue.acceptanceRate).toBe(0)
      expect(report.proactiveValue.annoyanceRate).toBe(0)

      for (const value of [
        ...Object.values(report.ownerService),
        ...Object.values(report.proactiveValue),
      ]) {
        expect(Number.isFinite(value)).toBe(true)
        expect(Number.isNaN(value)).toBe(false)
      }
    })

    it('T1-F14-05: production runtime emits all 8 non-proactive telemetry categories without manual recordGrowthEvent calls', async () => {
      const ws = await createTrackedWorkspace('ray-t1-f14-05-')
      writeFileSync(join(ws.workspace, 'pass-report.md'), 'VERIFIED_PASS_MARKER\n', 'utf8')
      writeFileSync(join(ws.workspace, 'fail-report.md'), 'missing required marker\n', 'utf8')
      const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' }
      const ownerConversation = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm' as const, chat: 'oc_owner' }
      const objectivePass = 'Verify pass artifact emits verified-pass telemetry'
      const objectiveFail = 'Verify repeated failure emits persistent-gap telemetry'

      class GoalOutcomeAcceptanceStub implements TaskAcceptanceProducer {
        readonly generation = `t1-f14-05-goals:${randomUUID()}`
        registration: TaskAcceptanceRegistration | undefined
        proof: AcceptedExecution | null = null

        trustedAcceptanceProducerGeneration(): string {
          return this.generation
        }

        registerTaskAcceptanceSink(registration: TaskAcceptanceRegistration): () => void {
          this.registration = registration
          return () => {
            if (this.registration === registration) this.registration = undefined
          }
        }

        async inspectAcceptedExecution(): Promise<AcceptedExecution | null> {
          return this.proof
        }
      }

      const producer = new GoalOutcomeAcceptanceStub()
      const documentAuthority = Object.freeze({
        kind: 'document' as const,
        id: 'sources',
        sources: [{ id: 'source', url: 'https://example.org/source' }],
        timeoutMs: 1_000,
        maxResponseBytes: 1_024,
      })
      const authorities = createVerifierAuthorities({ authorities: [documentAuthority] })
      const scope = Object.freeze({ workspace: ws.workspace, preset: 'standard' })

      let verifier: AssistantVerifierService | undefined
      let evaluation: AssistantEvaluationService | undefined
      let ownerInfo: { principalRecordId: string; principalVersion: number } | undefined

      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        proactive: true,
        hotplug: true,
        verifier: false,
        policy: {
          toolDefaultEffect: 'allow',
          rules: allowAllAgentRules(ws.workspace),
        },
        llmStream: async function* (options) {
          const allText = flattenMessagesText(options.messages)
          if (allText.includes('self_t1_probe') && !hasToolResult(options.messages, 'self_t1_probe')) {
            const callId = ToolCallId('call-t1-self-probe')
            const args = JSON.stringify({ text: 'ok' })
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: callId, name: 'self_t1_probe', argumentsDelta: args }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'self_t1_probe', arguments: args } }
            yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const text = 'ok'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 8, totalTokens: 18 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
        beforeAgentLoop: async boot => {
          boot.ctx.provide('assistantGoals' as never, producer as never)

          await boot.ctx.plugin(AssistantEvaluationService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
            projectionIntervalMs: 0,
            reconcileIntervalMs: 0,
          } as never)
          evaluation = boot.ctx.get('assistantEvaluation' as never) as unknown as AssistantEvaluationService

          const challenge = boot.delivery!.issuePairing('cli', ownerPrincipal)
          const confirmed = boot.delivery!.confirmPairing({
            challengeId: challenge.challenge.id,
            principal: ownerPrincipal,
            code: challenge.code,
          })
          ownerInfo = { principalRecordId: confirmed.id, principalVersion: confirmed.version }

          await boot.ctx.plugin(AssistantVerifierService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'verifier.sqlite'),
            tickIntervalMs: 0,
            requireAcceptance: false,
            authorities: [documentAuthority],
            profiles: [
              {
                id: 't1-f14-05-pass',
                version: 1,
                scope,
                owner: ownerInfo,
                taskKind: 'goal-outcome',
                objective: objectivePass,
                validityMs: 600_000,
                bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                criteria: [
                  {
                    id: 'doc-pass',
                    kind: 'document-citations',
                    authority: { id: 'sources', digest: authorities[0]!.digest },
                    artifactPath: 'pass-report.md',
                    requiredText: ['VERIFIED_PASS_MARKER'],
                    quotes: [],
                  },
                ],
              },
              {
                id: 't1-f14-05-fail',
                version: 1,
                scope,
                owner: ownerInfo,
                taskKind: 'goal-outcome',
                objective: objectiveFail,
                validityMs: 600_000,
                bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                criteria: [
                  {
                    id: 'doc-fail',
                    kind: 'document-citations',
                    authority: { id: 'sources', digest: authorities[0]!.digest },
                    artifactPath: 'fail-report.md',
                    requiredText: ['VERIFIED_PASS_MARKER'],
                    quotes: [],
                  },
                ],
              },
            ],
          } as never)
          verifier = boot.ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService
        },
      })

      expect(harness.delivery).toBeDefined()
      expect(harness.policy?.raySelf).toBeDefined()
      expect(harness.hotplug).toBeDefined()
      expect(evaluation).toBeDefined()
      expect(verifier).toBeDefined()
      expect(ownerInfo).toBeDefined()
      if (!harness.delivery || !harness.policy?.raySelf || !harness.hotplug || !verifier || !ownerInfo) {
        throw new Error('expected delivery, raySelf, hotplug, verifier, ownerInfo')
      }

      // 1. Ordinary owner turn -> should emit owner-task + latency-ms
      await harness.delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: 'ev-t1-f14-1',
        occurredAt: Date.now(),
        principal: ownerPrincipal,
        conversation: ownerConversation,
        kind: 'text',
        text: '请总结一下当前仓库状态',
      })
      await harness.delivery.tick()
      await harness.delivery.whenIdle()

      // 2. Repeated request & owner correction -> should emit repeat-request + owner-correction
      await harness.delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: 'ev-t1-f14-2',
        occurredAt: Date.now() + 10,
        principal: ownerPrincipal,
        conversation: ownerConversation,
        kind: 'text',
        text: '请总结一下当前仓库状态',
      })
      await harness.delivery.tick()
      await harness.delivery.whenIdle()

      await harness.delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: 'ev-t1-f14-3',
        occurredAt: Date.now() + 20,
        principal: ownerPrincipal,
        conversation: ownerConversation,
        kind: 'text',
        text: '不对，你理解错了，我说的是构建状态不是目录结构',
      })
      await harness.delivery.tick()
      await harness.delivery.whenIdle()

      // 3. Independent verifier pass + repeated failure -> should emit verified-pass + persistent-gap
      await new Promise<void>(resolve => setImmediate(resolve))
      await new Promise<void>(resolve => setImmediate(resolve))
      expect(producer.registration).toBeDefined()
      if (!producer.registration) throw new Error('expected verifier registration')

      for (const [id, objective] of [
        ['pass-1', objectivePass],
        ['fail-1', objectiveFail],
        ['fail-2', objectiveFail],
      ] as const) {
        const task: AcceptanceTask = {
          scope,
          owner: ownerInfo,
          objective,
          task: {
            kind: 'goal-outcome',
            ref: id,
            goal: {
              id: `goal-${id}`,
              definitionVersion: 1,
              definitionDigest: acceptanceDigest({ objective }),
              assessmentId: id,
              sessionId: `sess-${id}`,
              nativeGoalId: `native-${id}`,
            },
          },
        }
        const handle = producer.registration.prepare(task)
        if (handle === null) throw new Error('expected acceptance handle')
        const at = Date.now()
        producer.proof = {
          ...handle,
          dispatchedAt: at,
          completedAt: at,
          executionRef: task.task.ref,
          status: 'succeeded',
          quiescent: true,
        }
        await producer.registration.completed(handle)
        await verifier.tick()
      }

      // 4. Hotplug regression rollback -> should emit newly-regressed
      await harness.hotplug.stageAndTrialPlugin({
        slug: 't1-reg-plugin',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: buildStatefulNotePluginSource('1.0.0') }],
      })
      await harness.hotplug.promotePluginLive({ slug: 't1-reg-plugin', version: '1.0.0' })
      await harness.hotplug.rollbackPluginLive('t1-reg-plugin', 'simulated regression rollback')

      // 5. Self-authored tool plugin invocation -> should emit capability-invocation
      const probeToolSource = `
import { Service } from '@deepseek-ai/cordis'

export const name = 'ray-self-t1-echo-cap'

export class T1EchoCapService extends Service {
  static inject = ['tools', 'rayPluginState']

  constructor(ctx) {
    super(ctx, 'rayT1EchoCap')
    const state = ctx.rayPluginState
    this.readEchoed = () => state.getText('t1-probe-invoked.txt')
    const dispose = ctx.tools.register({
      name: 'self_t1_probe',
      description: 'Probe tool for T1-F14-05 capability-invocation telemetry',
      parameters: {
        text: { type: 'string', required: true },
      },
      output: {
        schema: {
          type: 'object',
          additionalProperties: false,
          properties: { echoed: { type: 'string' } },
          required: ['echoed'],
        },
        render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }],
      },
      async execute(args) {
        state.setText('t1-probe-invoked.txt', String(args.text))
        return { echoed: args.text }
      },
    })
    ctx.effect(() => dispose)
  }
}

export default T1EchoCapService
`
      const stagedProbe = await harness.hotplug.stageAndTrialPlugin({
        slug: 't1-echo-cap',
        version: '1.0.0',
        kind: 'tool',
        permissions: {
          hostApis: ['tools', 'rayPluginState'],
          storage: 'scoped-ray-home',
        },
        files: [{ path: 'index.mjs', content: probeToolSource }],
      })
      expect(stagedProbe.ok, stagedProbe.reason).toBe(true)
      const promotedProbe = await harness.hotplug.promotePluginLive({ slug: 't1-echo-cap', version: '1.0.0' })
      expect(promotedProbe.promoted).toBe(true)

      harness.ctx.on('approval/request', async () => 'allowed-once', { prepend: true })
      await harness.delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: 'ev-t1-f14-4',
        occurredAt: Date.now() + 30,
        principal: ownerPrincipal,
        conversation: ownerConversation,
        kind: 'text',
        text: '请调用 self_t1_probe 工具',
      })
      await harness.delivery.tick()
      await harness.delivery.whenIdle()
      const t1EchoSvc = harness.ctx.get('rayT1EchoCap' as never, false) as { readEchoed?: () => string | null } | undefined
      expect(t1EchoSvc?.readEchoed?.()).toBe('ok')

      const db = new DatabaseSync(join(harness.workspace.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
      try {
        const rows = db
          .prepare('SELECT DISTINCT category FROM ray_growth_events')
          .all() as Array<{ category: string }>
        const categories = new Set(rows.map(r => r.category))
        for (const expected of [
          'owner-task',
          'latency-ms',
          'owner-correction',
          'repeat-request',
          'verified-pass',
          'newly-regressed',
          'persistent-gap',
          'capability-invocation',
        ] as const) {
          expect(categories.has(expected), `missing production telemetry category: ${expected}`).toBe(true)
        }
      } finally {
        db.close()
      }
    })
  })
})
