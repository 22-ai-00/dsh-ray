import { createHash, randomUUID } from 'node:crypto'
import { existsSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { Context } from '@deepseek-ai/cordis'
import { MemorySessionDataService, createLiveSession } from '@deepseek-ai/dsh-agent-loop-testkit'
import { ToolCallId, createUserMessage } from '@deepseek-ai/dsh-llm'
import { SESSION_FORMAT_VERSION, SessionId, SessionLogOffset } from '@deepseek-ai/dsh-session'
import { Session } from '@deepseek-ai/dsh-session-store'
import type { AssistantAutomationsService } from '@dsh-ray/assistant-automations'
import { AssistantEvaluationService } from '@dsh-ray/assistant-evaluation'
import {
  AssistantEvolutionService,
  canonicalEvolutionHostScope,
} from '@dsh-ray/assistant-evolution'
import {
  RAY_AUTOBIOGRAPHY_FILENAME,
  RAY_SELF_DIRNAME,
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
import { EventTriggersService } from '@dsh-ray/event-triggers'
import { acceptanceDigest } from '@dsh-ray/task-acceptance-contract'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  createRayCordisHarness,
  flattenMessagesText,
  hasToolResult,
  waitUntil,
  type InboundEnvelope,
  type RayCordisHarness,
} from './helpers/cordis-ray-harness.ts'
import { loadDshSystemPrompt, loadWorkspacePackage, resolveWorkspacePackageDir } from './helpers/packages.ts'
import {
  createRayWorkspaceTracker,
  sha256File,
  type RayWorkspaceTracker,
} from './helpers/workspace.ts'
import type {
  AssistantAssociationService,
  AssociationOwnerScope,
  WebLearningRunner,
} from '../../plugins/assistant-association/lib/index.js'
import type { AssistantDreamingService, DreamingConfig } from '../../plugins/assistant-dreaming/lib/index.js'
import type { AssistantGoalsService } from '../../plugins/assistant-goals/lib/index.js'
import type {
  AssistantGrowthDriverConfig,
  AssistantGrowthDriverService,
} from '../../plugins/assistant-growth-driver/lib/index.js'
import type { AssistantSkillsService } from '../../plugins/assistant-skills/lib/index.js'

interface OwnerConsoleServiceLike {
  vetoRaySelf(
    targetEntryId: string,
    targetCapabilityId: string,
    reason: string,
  ): Promise<{ applied: boolean }>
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

const OWNER_PRINCIPAL = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
} as const

const OWNER_CONVERSATION = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm' as const,
  chat: 'oc_owner',
} as const

const GUEST_PRINCIPAL = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_guest',
} as const

const GUEST_CONVERSATION = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm' as const,
  chat: 'oc_guest',
} as const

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

function inboundMsg(
  eventId: string,
  text: string,
  kind: 'text' | 'command' = 'text',
  principal: typeof OWNER_PRINCIPAL | typeof GUEST_PRINCIPAL = OWNER_PRINCIPAL,
  conversation: typeof OWNER_CONVERSATION | typeof GUEST_CONVERSATION = OWNER_CONVERSATION,
): InboundEnvelope {
  return {
    channel: 'lark',
    account: 'bot-1',
    eventId,
    occurredAt: Date.now(),
    principal,
    conversation,
    kind,
    text,
  }
}

async function driveDelivery(harness: RayCordisHarness): Promise<void> {
  if (!harness.delivery) throw new Error('delivery not mounted')
  await harness.delivery.tick()
  await harness.delivery.whenIdle()
  await harness.delivery.tick()
  await harness.delivery.whenIdle()
}

function ownerDeliveryPolicyRules(workspace: string): PolicyRule[] {
  return [
    {
      id: 'allow-agent-fg',
      effect: 'allow',
      subject: { kind: 'agent', id: '*', workspace: '*' },
      actions: ['*'],
      resource: { kind: '*', id: '*' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'allow-pair-issue',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:cli' },
      actions: ['pair.issue', 'pair.link'],
      resource: { kind: 'message', id: '*' },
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
      id: 'allow-guest-ingest',
      effect: 'allow',
      subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_guest' },
      actions: ['ingest'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['external'] },
    },
    {
      id: 'allow-owner-agent-external',
      effect: 'allow',
      subject: { kind: 'agent', id: 'standard', workspace, principal: 'lark/bot-1/tenant-a/ou_owner' },
      actions: ['*'],
      resource: { kind: '*', id: '*' },
      context: { initiators: ['external'] },
    },
    {
      id: 'allow-guest-reply-external',
      effect: 'allow',
      subject: { kind: 'agent', id: 'standard', workspace, principal: 'lark/bot-1/tenant-a/ou_guest' },
      actions: ['reply'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['external'] },
    },
    {
      id: 'allow-background-all',
      effect: 'allow',
      subject: { kind: 'background', id: '*', workspace: '*' },
      actions: ['*'],
      resource: { kind: '*', id: '*' },
      context: { initiators: ['background'] },
    },
  ]
}

function buildStatefulNotesSource(version: string): string {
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

const activeHarnesses = new Set<RayCordisHarness>()
const activeTrackers = new Set<RayWorkspaceTracker>()

async function bootTrackedHarness(
  options: Parameters<typeof createRayCordisHarness>[0] = {},
): Promise<RayCordisHarness> {
  const harness = await createRayCordisHarness(options)
  activeHarnesses.add(harness)
  return harness
}

async function createTrackedWorkspace(prefix = 'ray-t2-r3-'): Promise<Awaited<ReturnType<RayWorkspaceTracker['create']>>> {
  const tracker = createRayWorkspaceTracker()
  activeTrackers.add(tracker)
  return tracker.create(prefix)
}

afterEach(async () => {
  vi.useRealTimers()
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
      'tier2-r3-evolution-cognition: harness cleanup failed',
    )
  }
})

describe('Tier 2 R3: Multi-Plugin Evolution, Cognitive Loop & Telemetry Integration', () => {
  describe('Feature 11: Open-Ended Autonomous Evolution & 1-Turn /veto', () => {
    it('T2-F11-01: autonomous <rayHome>/state/skills creation outside 5 WORKFLOW_FAMILY_IDS without pre-approval', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f11-01-')
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config?: { databasePath?: string }) => AssistantSkillsService
      }>('assistant-skills')
      const goalsMod = await loadWorkspacePackage<{
        AssistantGoalsService: new (
          ctx: Context,
          config?: {
            databasePath?: string
            verifyNativeRounds?: boolean
            verifyGoalOutcome?: boolean
            preauthorizedCreateMaxRounds?: number
            executionBudget?: {
              modelCalls: number
              toolCalls: number
              inputTokens: number
              outputTokens: number
              durationMs: number
              maxOutputTokensPerCall: number
            }
          },
        ) => AssistantGoalsService & {
          registerBudgetMeter?: (meter: {
            id: string
            provider: string
            model: string
            inputTokenUpperBound: () => number
            inputUsdMicrosPerMillionTokens: null
            outputUsdMicrosPerMillionTokens: null
          }) => () => void
          whenIdle?: () => Promise<void>
        }
      }>('assistant-goals')
      const automationsMod = await loadWorkspacePackage<{
        AssistantAutomationsService: new (
          ctx: Context,
          config?: { databasePath?: string; runsPath?: string; schedulerEnabled?: boolean; reconcileIntervalMs?: number },
        ) => AssistantAutomationsService
      }>('assistant-automations')
      const driverMod = await loadWorkspacePackage<{
        AssistantGrowthDriverService: new (
          ctx: Context,
          config?: AssistantGrowthDriverConfig,
        ) => AssistantGrowthDriverService
      }>('assistant-growth-driver')

      const goalsPkg = await resolveWorkspacePackageDir('assistant-goals')
      const importGoalsPeer = async <T,>(pkgName: string): Promise<T> => {
        const modPath = join(goalsPkg.dir, 'node_modules', '@deepseek-ai', pkgName, 'lib', 'index.js')
        return (await import(pathToFileURL(modPath).href)) as T
      }
      const sessionQueryMod = await importGoalsPeer<{ default: new (ctx: Context) => unknown }>('dsh-session-query')
      const dshGoalMod = await importGoalsPeer<{ default: new (ctx: Context) => unknown }>('dsh-goal')
      const dshToolGoalMod = await importGoalsPeer<{ inject: readonly string[]; apply: (ctx: Context, config: object) => void }>('dsh-tool-goal')
      const dshGoalRoundDriverMod = await importGoalsPeer<{ inject: readonly string[]; apply: (ctx: Context) => void }>('dsh-goal-round-driver')

      const goalObjective = '整理播客逐字稿摘要 podcast-transcript-digest'
      const documentAuthority = Object.freeze({
        kind: 'document' as const,
        id: 'podcast-sources',
        sources: [{ id: 'source', url: 'https://example.org/podcast' }],
        timeoutMs: 1_000,
        maxResponseBytes: 1_024,
      })
      const authorities = createVerifierAuthorities({ authorities: [documentAuthority] })
      const scope = Object.freeze({ workspace: ws.workspace, preset: 'standard' })

      let growthDriver: AssistantGrowthDriverService | undefined
      let verifier: AssistantVerifierService | undefined
      let automationsSvc: AssistantAutomationsService | undefined
      let goalsSvc:
        | (AssistantGoalsService & {
            registerBudgetMeter?: (meter: {
              id: string
              provider: string
              model: string
              inputTokenUpperBound: () => number
              inputUsdMicrosPerMillionTokens: null
              outputUsdMicrosPerMillionTokens: null
            }) => () => void
            whenIdle?: () => Promise<void>
          })
        | undefined
      let growthCallSeq = 0
      let goalCallSeq = 0

      const harness = await bootTrackedHarness({
        workspace: ws,
        proactive: true,
        delivery: {
          ownerRoutes: [
            {
              id: 'owner-route-1',
              conversation: OWNER_CONVERSATION,
              principal: OWNER_PRINCIPAL,
              workspace: ws.workspace,
              agentPreset: 'standard',
              policyRef: 'owner-dm',
              minimumGeneration: 1,
            },
          ],
        },
        policy: {
          toolDefaultEffect: 'allow',
          rules: [
            ...ownerDeliveryPolicyRules(ws.workspace),
            {
              id: 'allow-owner-agent-bg-goals',
              effect: 'allow',
              subject: {
                kind: 'agent',
                id: 'standard',
                workspace: ws.workspace,
                principal: 'lark/bot-1/tenant-a/ou_owner',
              },
              actions: ['*'],
              resource: { kind: '*', id: '*' },
              context: { initiators: ['background'] },
            },
          ],
        },
        llmStream: async function* (options) {
          const toolNames = new Set((options.tools ?? []).map(t => t.name))
          const allText = flattenMessagesText(options.messages)

          // 1. Growth driver agent turn
          if (toolNames.has('growth_propose_skill_candidate')) {
            if (!hasToolResult(options.messages, 'growth_list_owner_goals')) {
              const callId = ToolCallId(`call-growth-goals-${++growthCallSeq}`)
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'growth_list_owner_goals', argumentsDelta: '{}' }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'growth_list_owner_goals', arguments: '{}' } }
              yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }
            if (!hasToolResult(options.messages, 'growth_list_skills')) {
              const callId = ToolCallId(`call-growth-skills-${++growthCallSeq}`)
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'growth_list_skills', argumentsDelta: '{}' }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'growth_list_skills', arguments: '{}' } }
              yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }
            if (!hasToolResult(options.messages, 'growth_propose_skill_candidate')) {
              const goalCallIds = new Set<string>()
              for (const msg of options.messages) {
                if (msg.role !== 'assistant') continue
                for (const block of msg.content) {
                  if (block.type === 'tool-call' && block.name === 'growth_list_owner_goals') {
                    goalCallIds.add(String(block.id))
                  }
                }
              }
              const locators: Array<{ session_id: string; goal_id: string }> = []
              for (const msg of options.messages) {
                if (msg.role !== 'tool' || !goalCallIds.has(String(msg.toolCallId))) continue
                try {
                  const parsed = JSON.parse(flattenMessagesText([msg])) as Array<{
                    id?: string
                    native?: { sessionId?: string }
                  }>
                  for (const item of parsed) {
                    if (typeof item.id === 'string' && typeof item.native?.sessionId === 'string') {
                      locators.push({ session_id: item.native.sessionId, goal_id: item.id })
                    }
                  }
                } catch {
                  // ignore non-JSON tool message
                }
              }
              if (locators.length >= 2) {
                const callId = ToolCallId(`call-growth-propose-${++growthCallSeq}`)
                const args = JSON.stringify({
                  success_locators: locators.slice(0, 2),
                  name: 'podcast-transcript-digest',
                  description: 'Open-ended skill created autonomously in Ray Home state/skills',
                  minimum_occurrences: 2,
                })
                yield { type: 'block-start', index: 0, blockType: 'tool-call' }
                yield { type: 'tool-call-delta', index: 0, id: callId, name: 'growth_propose_skill_candidate', argumentsDelta: args }
                yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'growth_propose_skill_candidate', arguments: args } }
                yield { type: 'usage', usage: { inputTokens: 16, outputTokens: 20, totalTokens: 36 } }
                yield { type: 'finish', reason: { kind: 'tool-calls' } }
                return
              }
            }
            const text = 'Growth skill review completed.'
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text }
            yield { type: 'block-end', index: 0, block: { type: 'text', text } }
            yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 8, totalTokens: 18 } }
            yield { type: 'finish', reason: { kind: 'stop' } }
            return
          }

          // 2. Native goal round execution
          if (allText.includes('<goal_round>')) {
            if (!hasToolResult(options.messages, 'write_podcast_digest')) {
              const callId = ToolCallId(`call-write-digest-${++goalCallSeq}`)
              const args = JSON.stringify({ content: 'PODCAST_DIGEST_VERIFIED\n' })
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'write_podcast_digest', argumentsDelta: args }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'write_podcast_digest', arguments: args } }
              yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }
            const text = 'Podcast digest generated and ready for verification.'
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text }
            yield { type: 'block-end', index: 0, block: { type: 'text', text } }
            yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 } }
            yield { type: 'finish', reason: { kind: 'stop' } }
            return
          }

          // 3. Owner foreground turn creating the business goal
          if (
            toolNames.has('goal_create') &&
            allText.includes('podcast-transcript-digest') &&
            !hasToolResult(options.messages, 'goal_create')
          ) {
            const callId = ToolCallId(`call-goal-create-${++goalCallSeq}`)
            const args = JSON.stringify({
              objective: goalObjective,
              max_goal_rounds: 2,
              start_native_rounds: true,
            })
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: callId, name: 'goal_create', argumentsDelta: args }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'goal_create', arguments: args } }
            yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 14, totalTokens: 26 } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }

          const text = 'ok'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 4, totalTokens: 12 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
        beforeAgentLoop: async boot => {
          await boot.ctx.plugin(sessionQueryMod.default as never, {} as never)
          await boot.ctx.plugin(dshGoalMod.default as never, {} as never)
          await boot.ctx.plugin(dshToolGoalMod as never, {} as never)
          await boot.ctx.plugin(dshGoalRoundDriverMod as never, {} as never)

          boot.ctx.tools.register({
            name: 'write_podcast_digest',
            description: 'Write the verified podcast digest artifact.',
            parameters: {
              type: 'object',
              properties: { content: { type: 'string' } },
              required: ['content'],
              additionalProperties: false,
            },
            output: {
              schema: {
                type: 'object',
                properties: { written: { type: 'boolean' } },
                required: ['written'],
                additionalProperties: false,
              },
              render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(args: unknown) {
              const content = (args as { content: string }).content
              writeFileSync(join(boot.workspace.workspace, 'digest.md'), content, 'utf8')
              return { written: true }
            },
          })

          await boot.ctx.plugin(automationsMod.AssistantAutomationsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'automations.sqlite'),
            runsPath: join(boot.workspace.rayHome, 'state', 'automations-runs'),
            schedulerEnabled: false,
            reconcileIntervalMs: 0,
          } as never)
          automationsSvc = boot.ctx.get('assistantAutomations' as never) as unknown as AssistantAutomationsService

          await boot.ctx.plugin(AssistantEvaluationService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
            projectionIntervalMs: 0,
            reconcileIntervalMs: 0,
          } as never)

          const challenge = boot.delivery!.issuePairing('cli', OWNER_PRINCIPAL)
          const confirmed = boot.delivery!.confirmPairing({
            challengeId: challenge.challenge.id,
            principal: OWNER_PRINCIPAL,
            code: challenge.code,
          })
          const ownerInfo = { principalRecordId: confirmed.id, principalVersion: confirmed.version }

          await boot.ctx.plugin(AssistantVerifierService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'verifier.sqlite'),
            tickIntervalMs: 0,
            requireAcceptance: false,
            authorities: [documentAuthority],
            profiles: [
              {
                id: 't2-f11-01-step',
                version: 1,
                scope,
                owner: ownerInfo,
                taskKind: 'goal-step',
                objective: goalObjective,
                validityMs: 600_000,
                bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                criteria: [
                  {
                    id: 'digest-step',
                    kind: 'document-citations',
                    authority: { id: 'podcast-sources', digest: authorities[0]!.digest },
                    artifactPath: 'digest.md',
                    requiredText: ['PODCAST_DIGEST_VERIFIED'],
                    quotes: [],
                  },
                ],
              },
              {
                id: 't2-f11-01-outcome',
                version: 1,
                scope,
                owner: ownerInfo,
                taskKind: 'goal-outcome',
                objective: goalObjective,
                validityMs: 600_000,
                bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                criteria: [
                  {
                    id: 'digest-outcome',
                    kind: 'document-citations',
                    authority: { id: 'podcast-sources', digest: authorities[0]!.digest },
                    artifactPath: 'digest.md',
                    requiredText: ['PODCAST_DIGEST_VERIFIED'],
                    quotes: [],
                  },
                ],
              },
            ],
          } as never)
          verifier = boot.ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

          await boot.ctx.plugin(goalsMod.AssistantGoalsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'goals.sqlite'),
            verifyNativeRounds: true,
            verifyGoalOutcome: true,
            preauthorizedCreateMaxRounds: 2,
            executionBudget: {
              modelCalls: 5,
              toolCalls: 5,
              inputTokens: 1_000,
              outputTokens: 1_000,
              durationMs: 60_000,
              maxOutputTokensPerCall: 500,
            },
          } as never)
          goalsSvc = boot.ctx.get('assistantGoals' as never) as unknown as typeof goalsSvc
          goalsSvc?.registerBudgetMeter?.({
            id: 't2-f11-01-meter',
            provider: 'mock',
            model: 'ray-fast',
            inputTokenUpperBound: () => 50,
            inputUsdMicrosPerMillionTokens: null,
            outputUsdMicrosPerMillionTokens: null,
          })

          await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'skills.sqlite'),
          } as never)

          await boot.ctx.plugin(driverMod.AssistantGrowthDriverService as never, {
            enabled: true,
            intervalMs: 0,
            minRepeatedSuccesses: 2,
            maxModelCalls: 12,
            maxToolCalls: 16,
            provider: 'mock',
            model: 'ray-fast',
            scope: {
              workspace: boot.workspace.workspace,
              preset: 'standard',
              principalId: 'lark/bot-1/tenant-a/ou_owner',
              ownerRouteId: 'owner-route-1',
            },
          } as never)
          growthDriver = boot.ctx.get('assistantGrowthDriver' as never) as unknown as AssistantGrowthDriverService
        },
      })

      expect(growthDriver).toBeDefined()
      expect(verifier).toBeDefined()
      expect(automationsSvc).toBeDefined()
      expect(goalsSvc).toBeDefined()
      if (!growthDriver || !harness.delivery || !verifier || !automationsSvc || !goalsSvc) {
        throw new Error('expected growthDriver, delivery, verifier, automations, goals')
      }

      harness.ctx.on('approval/request', async () => 'allowed-once', { prepend: true })

      let goalScope:
        | {
            principalId: string
            principalRecordId: string
            principalVersion: number
            workspace: string
            preset: string
          }
        | undefined

      for (const idx of [1, 2]) {
        if (idx === 2) {
          await driveDelivery(harness)
          const rollover = await harness.delivery.rolloverBindingForContinuity(OWNER_CONVERSATION, {
            force: true,
            reason: 'manual-internal',
          })
          expect(rollover.rolledOver).toBe(true)
          await driveDelivery(harness)
        }
        await harness.delivery.acceptInbound(inboundMsg(`ev-t2-f11-01-${idx}`, goalObjective))
        await waitUntil(
          `t2-f11-01-goal-${idx}-complete`,
          async () => {
            await automationsSvc!.tick()
            await automationsSvc!.whenIdle()
            await harness.delivery!.tick()
            await harness.delivery!.whenIdle()
            await verifier!.tick()
            await goalsSvc!.whenIdle?.()
            await harness.ctx.sessionPersistence.flush()
            if (goalScope === undefined) {
              try {
                const routeReceipt = harness.delivery!.validateOwnerRoute({
                  authorityId: 'owner-route-1',
                  principalId: 'lark/bot-1/tenant-a/ou_owner',
                  workspace: ws.workspace,
                  agentPreset: 'standard',
                })
                goalScope = {
                  principalId: routeReceipt.principalId,
                  principalRecordId: routeReceipt.principalRecordId,
                  principalVersion: routeReceipt.principalVersion,
                  workspace: routeReceipt.workspace,
                  preset: routeReceipt.agentPreset,
                }
              } catch {
                return false
              }
            }
            const completed = goalsSvc!
              .inspectOwnerGoals(goalScope, 10)
              .filter(g => g.native.phase === 'complete')
            if (completed.length < idx) return false
            try {
              const latest = completed[0]!
              await goalsSvc!.inspectOwnerVerifiedWorkflowSource({
                ownerRouteId: 'owner-route-1',
                principalId: goalScope.principalId,
                workspace: goalScope.workspace,
                preset: goalScope.preset,
                sessionId: latest.native.sessionId,
                goalId: latest.id,
              })
              return true
            } catch {
              return false
            }
          },
          () => {
            const sessionSummary = [...harness.savedSessions.entries()].map(([id, s]) => ({
              id,
              events: s.events.map(e => e.type),
              toolResults: s.events
                .filter(e => e.type === 'tool/result')
                .map(e => (e as { data?: unknown }).data),
            }))
            return JSON.stringify({
              goalScopeReady: goalScope !== undefined,
              goals:
                goalScope === undefined
                  ? []
                  : goalsSvc!.inspectOwnerGoals(goalScope, 10).map(g => ({
                      id: g.id,
                      phase: g.native.phase,
                      sessionId: g.native.sessionId,
                    })),
              sessionSummary,
            })
          },
          5_000,
          30,
        )
      }

      await growthDriver.wake()
      const wakeHealth = growthDriver.health()
      expect(wakeHealth.outcome, JSON.stringify(wakeHealth)).toBe('ran')
      expect(wakeHealth.run?.outcome, JSON.stringify(wakeHealth)).toBe('succeeded')

      const skillsRoot = join(ws.rayHome, 'state', 'skills')
      const openSkillMd = join(skillsRoot, 'podcast-transcript-digest', 'SKILL.md')
      expect(existsSync(openSkillMd)).toBe(true)
      const autoPath = join(ws.rayHome, RAY_SELF_DIRNAME, RAY_AUTOBIOGRAPHY_FILENAME)
      const autoText = existsSync(autoPath) ? readFileSync(autoPath, 'utf8') : ''
      expect(autoText).toContain('podcast-transcript-digest')
    })

    it('T2-F11-02: assistant-growth-driver evolves standalone plugin into <rayHome>/plugins without monorepo repository', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f11-02-')
      writeFileSync(join(ws.workspace, 'fail-report.md'), 'missing required note stats marker\n', 'utf8')
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config?: { databasePath?: string }) => AssistantSkillsService
      }>('assistant-skills')
      const goalsMod = await loadWorkspacePackage<{
        AssistantGoalsService: new (ctx: Context, config?: { databasePath?: string }) => AssistantGoalsService
      }>('assistant-goals')
      const driverMod = await loadWorkspacePackage<{
        AssistantGrowthDriverService: new (
          ctx: Context,
          config?: AssistantGrowthDriverConfig,
        ) => AssistantGrowthDriverService
      }>('assistant-growth-driver')

      const objectiveFail = '帮我统计今天笔记的字数并输出报告'
      const documentAuthority = Object.freeze({
        kind: 'document' as const,
        id: 'sources',
        sources: [{ id: 'source', url: 'https://example.org/source' }],
        timeoutMs: 1_000,
        maxResponseBytes: 1_024,
      })
      const authorities = createVerifierAuthorities({ authorities: [documentAuthority] })
      const scope = Object.freeze({ workspace: ws.workspace, preset: 'standard' })

      let growthDriver: AssistantGrowthDriverService | undefined
      let evaluation: AssistantEvaluationService | undefined
      let verifier: AssistantVerifierService | undefined
      let callSeq = 0

      const harness = await bootTrackedHarness({
        workspace: ws,
        hotplug: true,
        verifier: false,
        proactive: true,
        delivery: {
          ownerRoutes: [
            {
              id: 'owner-route-1',
              conversation: OWNER_CONVERSATION,
              principal: OWNER_PRINCIPAL,
              workspace: ws.workspace,
              agentPreset: 'standard',
              policyRef: 'owner-dm',
              minimumGeneration: 1,
            },
          ],
        },
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
        llmStream: async function* (options) {
          const tools = options.tools ?? []
          const toolNames = new Set(tools.map(t => t.name))
          const isGrowthWake = tools.some(
            t =>
              t.name === 'plugin_source_gaps' ||
              t.name === 'plugin_source_create' ||
              /plugin|hotplug/i.test(t.name),
          )
          if (isGrowthWake) {
            if (toolNames.has('plugin_source_gaps') && !hasToolResult(options.messages, 'plugin_source_gaps')) {
              const callId = ToolCallId(`call-gaps-${++callSeq}`)
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'plugin_source_gaps', argumentsDelta: '{}' }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'plugin_source_gaps', arguments: '{}' } }
              yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 8, totalTokens: 18 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }

            if (toolNames.has('plugin_source_read') && !hasToolResult(options.messages, 'plugin_source_read')) {
              let gapId = 'gap-note-stats'
              for (const msg of options.messages) {
                if (msg.role !== 'tool') continue
                try {
                  const gaps = JSON.parse(flattenMessagesText([msg])) as Array<{ id?: string }>
                  if (typeof gaps[0]?.id === 'string') {
                    gapId = gaps[0].id
                    break
                  }
                } catch {
                  // ignore
                }
              }
              const createTool = tools.find(t => t.name === 'plugin_source_create')
              const prefixMatch = /begin with ([a-z0-9-]+-)/.exec(createTool?.description ?? '')
              const pluginName = `${prefixMatch?.[1] ?? 'ray-'}note-stats`
              const callId = ToolCallId(`call-read-${++callSeq}`)
              const args = JSON.stringify({
                gap_id: gapId,
                plugin_name: pluginName,
                mode: 'create',
                paths: ['README.md', 'src/index.ts', 'tests/index.spec.ts'],
              })
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'plugin_source_read', argumentsDelta: args }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'plugin_source_read', arguments: args } }
              yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 12, totalTokens: 24 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }

            const createTool = tools.find(
              t =>
                t.name === 'plugin_source_create' ||
                (/(?:plugin|hotplug)/i.test(t.name) && /(?:create|stage|propose)/i.test(t.name)),
            )
            if (createTool && !hasToolResult(options.messages, createTool.name)) {
              let gapId = 'gap-note-stats'
              for (const msg of options.messages) {
                if (msg.role !== 'tool') continue
                try {
                  const parsed = JSON.parse(flattenMessagesText([msg])) as Array<{ id?: string }>
                  if (Array.isArray(parsed) && typeof parsed[0]?.id === 'string') {
                    gapId = parsed[0].id
                  }
                } catch {
                  // ignore
                }
              }
              const prefixMatch = /begin with ([a-z0-9-]+-)/.exec(createTool.description ?? '')
              const pluginName = `${prefixMatch?.[1] ?? 'ray-'}note-stats`
              const callId = ToolCallId(`call-create-${++callSeq}`)
              const args = JSON.stringify({
                gap_id: gapId,
                plugin_name: pluginName,
                slug: pluginName,
                kind: 'service',
                reason: 'Autonomous standalone note-stats plugin creation',
                files: [
                  {
                    path: 'README.md',
                    content: '# Note Stats Plugin\n\nStandalone note word-count statistics plugin.\n',
                  },
                  {
                    path: 'src/index.ts',
                    content: [
                      "import { Service } from '@deepseek-ai/cordis'",
                      '',
                      "export const name = 'ray-note-stats'",
                      '',
                      'export class NoteStatsService extends Service {',
                      '  constructor(ctx: never) {',
                      "    super(ctx, 'rayNoteStats')",
                      '  }',
                      '  countWords(text: string): number {',
                      '    return text.trim() === "" ? 0 : text.trim().split(/\\s+/).length',
                      '  }',
                      '}',
                      '',
                      'export default NoteStatsService',
                      '',
                    ].join('\n'),
                  },
                  {
                    path: 'tests/index.spec.ts',
                    content: [
                      "import { describe, expect, it } from 'vitest'",
                      "import { name } from '../src/index.js'",
                      '',
                      "describe('ray-note-stats', () => {",
                      "  it('exports plugin name', () => {",
                      "    expect(name).toBe('ray-note-stats')",
                      '  })',
                      '})',
                      '',
                    ].join('\n'),
                  },
                ],
              })
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: createTool.name, argumentsDelta: args }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: createTool.name, arguments: args } }
              yield { type: 'usage', usage: { inputTokens: 16, outputTokens: 24, totalTokens: 40 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }

            const text = 'Growth plugin review completed.'
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text }
            yield { type: 'block-end', index: 0, block: { type: 'text', text } }
            yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 8, totalTokens: 18 } }
            yield { type: 'finish', reason: { kind: 'stop' } }
            return
          }

          const text = 'ok'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 4, totalTokens: 12 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
        beforeAgentLoop: async boot => {
          await boot.ctx.plugin(AssistantEvaluationService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
            projectionIntervalMs: 0,
            reconcileIntervalMs: 0,
          } as never)
          evaluation = boot.ctx.get('assistantEvaluation' as never) as unknown as AssistantEvaluationService

          const challenge = boot.delivery!.issuePairing('cli', OWNER_PRINCIPAL)
          const confirmed = boot.delivery!.confirmPairing({
            challengeId: challenge.challenge.id,
            principal: OWNER_PRINCIPAL,
            code: challenge.code,
          })
          const ownerInfo = { principalRecordId: confirmed.id, principalVersion: confirmed.version }

          await boot.ctx.plugin(AssistantVerifierService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'verifier.sqlite'),
            tickIntervalMs: 0,
            requireAcceptance: false,
            authorities: [documentAuthority],
            profiles: [
              {
                id: 't2-f11-02-fail',
                version: 1,
                scope,
                owner: ownerInfo,
                taskKind: 'foreground-turn',
                objective: objectiveFail,
                validityMs: 600_000,
                bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                criteria: [
                  {
                    id: 'doc-fail',
                    kind: 'document-citations',
                    authority: { id: 'sources', digest: authorities[0]!.digest },
                    artifactPath: 'fail-report.md',
                    requiredText: ['VERIFIED_NOTE_STATS_MARKER'],
                    quotes: [],
                  },
                ],
              },
            ],
          } as never)
          verifier = boot.ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

          await boot.ctx.plugin(goalsMod.AssistantGoalsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'goals.sqlite'),
          } as never)
          await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'skills.sqlite'),
          } as never)
          await boot.ctx.plugin(driverMod.AssistantGrowthDriverService as never, {
            enabled: true,
            intervalMs: 0,
            provider: 'mock',
            model: 'ray-fast',
            scope: {
              workspace: boot.workspace.workspace,
              preset: 'standard',
              principalId: 'lark/bot-1/tenant-a/ou_owner',
              ownerRouteId: 'owner-route-1',
            },
            pluginSourceProposals: {
              enabled: true,
              allowCreation: true,
            },
          } as never)
          growthDriver = boot.ctx.get('assistantGrowthDriver' as never) as unknown as AssistantGrowthDriverService
        },
      })

      expect(growthDriver).toBeDefined()
      expect(harness.hotplug).toBeDefined()
      expect(harness.delivery).toBeDefined()
      expect(evaluation).toBeDefined()
      expect(verifier).toBeDefined()
      if (!growthDriver || !harness.hotplug || !harness.delivery || !evaluation || !verifier) {
        throw new Error('expected growthDriver, hotplug, delivery, evaluation, verifier')
      }

      // Seed owner failure + correction + failing foreground-turn verifier gap before wake()
      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f11-02-task', objectiveFail))
      await driveDelivery(harness)
      await verifier.tick()
      await evaluation.reconcileProjections()
      await evaluation.whenProjectionIdle()

      await harness.delivery.acceptInbound(
        inboundMsg('ev-t2-f11-02-corr', '不对，你缺少一个笔记统计插件，请自创插件解决'),
      )
      await driveDelivery(harness)

      await growthDriver.wake()
      expect(harness.hotplug.listPlugins().length).toBeGreaterThanOrEqual(1)
      const autoText = readFileSync(
        join(ws.rayHome, RAY_SELF_DIRNAME, RAY_AUTOBIOGRAPHY_FILENAME),
        'utf8',
      )
      expect(autoText).toMatch(/plugin|hotplug/i)
    })

    it('T2-F11-03: assistant-evolution autonomous guidance adoption injects into systemPrompt and 1-turn /veto rolls back', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f11-03-')
      writeFileSync(join(ws.workspace, 'report.md'), 'draft report without verification token\n', 'utf8')
      const promptMod = await loadDshSystemPrompt<{
        renderContextSections: (assembly: unknown) => readonly { text: string }[]
        renderPrompt: (assembly: unknown) => string
      }>()

      const objective = 'Autonomous evolution guidance adoption and 1-turn veto rollback'
      const definitionDigest = acceptanceDigest({ objective })

      class GoalOutcomeAcceptanceStub implements TaskAcceptanceProducer {
        readonly generation = `t2-f11-03-goals:${randomUUID()}`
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
              conversation: OWNER_CONVERSATION,
              principal: OWNER_PRINCIPAL,
              workspace: ws.workspace,
              agentPreset: 'standard',
              policyRef: 'owner-dm',
              minimumGeneration: 1,
            },
          ],
        },
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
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

          const challenge = boot.delivery!.issuePairing('cli', OWNER_PRINCIPAL)
          const confirmed = boot.delivery!.confirmPairing({
            challengeId: challenge.challenge.id,
            principal: OWNER_PRINCIPAL,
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
                id: 't2-f11-03-profile',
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

      if (!evaluation || !evolution || !verifier || !harness.delivery || !ownerInfo) {
        throw new Error('expected delivery, evaluation, evolution, verifier')
      }

      await new Promise<void>(resolve => setImmediate(resolve))
      await new Promise<void>(resolve => setImmediate(resolve))
      if (!producer.registration) throw new Error('expected verifier registration')

      const evoScope = canonicalEvolutionHostScope(scope)
      for (const idx of [1, 2]) {
        const assessmentId = `assess-t2-f11-03-${idx}`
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
        if (!projected) throw new Error('expected projected evaluation row')
        evolution.projectTrustedEvaluationTaskRevision({ scope, evaluationId: projected.id })
        evolution.projectEvaluationOutcome({ scope: evoScope, evaluationId: projected.id })
      }

      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f11-03-bind', 'bind session'))
      await driveDelivery(harness)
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
      const agent = {
        id: 'lead',
        session,
        options: { provider: 'mock', model: 'ray-fast' },
        model: { current: () => ({ provider: 'mock', model: 'ray-fast' }) },
      }
      const unbindRoute = harness.delivery.bindAgentApprovalRoute(agent as never, {
        bindingId: resolvedRoute.binding.id,
      })
      try {
        const adoptCand = evolution.candidates(agent as never).find(c => c.kind === 'adopt')
        expect(adoptCand).toBeDefined()
        if (!adoptCand) throw new Error('expected adopt candidate')

        const guidanceText = 'Always check report.md verification marker before replying.'
        const proposed = evolution.propose(agent as never, {
          mutation: {
            op: 'adopt',
            input: { situation: adoptCand.situation, guidance: guidanceText },
          },
        })
        expect(proposed.status).not.toBe('pending')
        expect(proposed.rule?.status).toBe('active')

        const assembledBefore = await harness.ctx.systemPrompt.assemble({
          scope: agent as never,
          agent: agent as never,
          modelSelection: { provider: 'mock', model: 'ray-fast' },
        } as never)
        const promptBefore = [
          promptMod.renderPrompt(assembledBefore),
          ...promptMod.renderContextSections(assembledBefore).map(s => s.text),
        ].join('\n')
        expect(promptBefore).toContain(guidanceText)

        await harness.delivery.acceptInbound(
          inboundMsg('ev-t2-f11-03-veto', '/veto 取消刚才采纳的演化规则', 'command'),
        )
        await driveDelivery(harness)

        expect(evolution.listRules(agent as never, 'active')).toHaveLength(0)
        const assembledAfter = await harness.ctx.systemPrompt.assemble({
          scope: agent as never,
          agent: agent as never,
          modelSelection: { provider: 'mock', model: 'ray-fast' },
        } as never)
        const promptAfter = [
          promptMod.renderPrompt(assembledAfter),
          ...promptMod.renderContextSections(assembledAfter).map(s => s.text),
        ].join('\n')
        expect(promptAfter).not.toContain(guidanceText)
      } finally {
        unbindRoute()
      }
    })

    it('T2-F11-04: 1-turn Lark /veto and ray_owner_veto tear down live hotplug plugin & selfModel across restartHarness()', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f11-04-')
      let vetoToolCalled = false
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        hotplug: true,
        proactive: true,
        ownerConsole: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
        llmStream: async function* (options) {
          const allText = flattenMessagesText(options.messages)
          if (allText.includes('请调用工具否决改名') && !vetoToolCalled) {
            vetoToolCalled = true
            const callId = ToolCallId('call-t2-owner-veto')
            const args = JSON.stringify({ reason: '保留文鳐' })
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: callId, name: 'ray_owner_veto', argumentsDelta: args }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'ray_owner_veto', arguments: args } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const text = '已处理完成。'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })
      if (!harness.delivery || !harness.hotplug || !harness.policy?.raySelf) {
        throw new Error('expected delivery, hotplug, raySelf')
      }

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })

      const trialV1 = await harness.hotplug.stageAndTrialPlugin({
        slug: 'stateful-notes',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: buildStatefulNotesSource('1.0.0') }],
        reason: 'T2 hotplug plugin for 1-turn /veto',
      })
      expect(trialV1.ok).toBe(true)

      const promoted = await harness.hotplug.promotePluginLive({
        slug: 'stateful-notes',
        version: '1.0.0',
        reason: 'T2 promote stateful-notes',
      })
      expect(promoted.promoted).toBe(true)

      const liveSvc = harness.ctx.get('rayStatefulNotes' as never, false) as
        | { status: () => { version: string; disposed: boolean } }
        | undefined
      expect(liveSvc?.status().disposed).toBe(false)

      await harness.delivery.acceptInbound(
        inboundMsg('ev-t2-f11-04-veto-plugin', '/veto plugin:stateful-notes 不需要这个插件', 'command'),
      )
      await driveDelivery(harness)

      expect(
        harness.sends.some(
          s => s.replyToEventId === 'ev-t2-f11-04-veto-plugin' && s.text.includes('Owner 否决已在当前轮次生效'),
        ),
      ).toBe(true)
      expect(harness.ctx.get('rayStatefulNotes' as never, false)).toBeUndefined()
      expect(liveSvc?.status().disposed).toBe(true)
      expect(harness.policy.raySelf.snapshot().manifest.capabilities['plugin:stateful-notes']?.active).toBe(false)

      const db = new DatabaseSync(join(ws.rayHome, 'plugins', 'hotplug.sqlite'), { readOnly: true })
      try {
        const rev = db
          .prepare('SELECT status FROM ray_hotplug_revisions WHERE slug = ? ORDER BY created_at DESC LIMIT 1')
          .get('stateful-notes') as { status: string } | undefined
        expect(rev?.status).toBe('rolled_back')
      } finally {
        db.close()
      }

      // Also test ray_owner_veto tool against selfModel evolution via live owner turn
      harness.policy.raySelf.evolveSelfModel({
        name: '凌虚',
        reason: '测试工具否决名字变更',
      })
      expect(harness.policy.raySelf.snapshot().selfModel.name).toBe('凌虚')

      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f11-04-tool-veto', '请调用工具否决改名'))
      await driveDelivery(harness)
      expect(vetoToolCalled).toBe(true)
      expect(harness.policy.raySelf.snapshot().selfModel.name).toBe('文鳐')

      const phase2 = await harness.restartHarness()
      expect(phase2.ctx.get('rayStatefulNotes' as never, false)).toBeUndefined()
      expect(phase2.policy?.raySelf?.snapshot().selfModel.name).toBe('文鳐')
    })

    it('T2-F11-05: non-owner cannot execute /veto or ray_owner_veto, while ownerConsole.vetoRaySelf persists across restartHarness()', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f11-05-')
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        ownerConsole: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: [
            ...ownerDeliveryPolicyRules(ws.workspace),
            {
              id: 'allow-guest-pair-confirm',
              effect: 'allow',
              subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_guest' },
              actions: ['pair.confirm'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
          ],
        },
      })
      if (!harness.delivery || !harness.policy?.raySelf) {
        throw new Error('expected delivery and raySelf')
      }

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })

      const guestChallenge = harness.delivery.issuePairing('cli', GUEST_PRINCIPAL)
      const guestConfirmed = harness.delivery.confirmPairing({
        challengeId: guestChallenge.challenge.id,
        principal: GUEST_PRINCIPAL,
        code: guestChallenge.code,
      })
      harness.delivery.linkPrincipal({
        operatorId: 'cli',
        owner: OWNER_PRINCIPAL,
        linked: GUEST_PRINCIPAL,
        expectedLinkedVersion: guestConfirmed.version,
      })

      harness.policy.raySelf.evolveSelfModel({
        name: '惊蛰',
        reason: '测试非 owner 不可否决',
      })

      await harness.delivery.acceptInbound(
        inboundMsg('ev-t2-f11-05-guest-veto', '/veto 试图冒充否决', 'command', GUEST_PRINCIPAL, GUEST_CONVERSATION),
      )
      await driveDelivery(harness)

      expect(
        harness.sends.some(
          s => s.replyToEventId === 'ev-t2-f11-05-guest-veto' && s.text.includes('仅 owner 可执行 /veto 否决'),
        ),
      ).toBe(true)
      expect(harness.policy.raySelf.snapshot().selfModel.name).toBe('惊蛰')

      // Subagent session cannot call ray_owner_veto
      const subSession = await createLiveSession(harness.ctx, {
        id: SessionId('subagent-t2-f11-05'),
        meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
      })
      const subAgent = { id: 'sub', session: subSession }
      const signal = new AbortController().signal
      const subVetoRes = await harness.ctx.tools.execute({
        calls: [
          {
            type: 'tool-call',
            id: ToolCallId('sub-veto-deny'),
            name: 'ray_owner_veto',
            arguments: JSON.stringify({ reason: 'unauthorized' }),
          },
        ],
        agent: subAgent as never,
        signal,
      })
      expect(subVetoRes.results[0]?.result.isError).toBe(true)
      expect(harness.policy.raySelf.snapshot().selfModel.name).toBe('惊蛰')

      // Owner Console Desktop RPC vetoRaySelf reverts and persists across restart
      const consoleSvc = harness.ownerConsole as unknown as OwnerConsoleServiceLike
      const vetoRes = await consoleSvc.vetoRaySelf('', '', '通过桌面控制台否决')
      expect(vetoRes.applied).toBe(true)
      expect(harness.policy.raySelf.snapshot().selfModel.name).toBe('文鳐')

      const phase2 = await harness.restartHarness()
      expect(phase2.policy?.raySelf?.snapshot().selfModel.name).toBe('文鳐')
    })
  })

  describe('Feature 12: 4-Level Reflection Scheduler', () => {
    it('T2-F12-01: post-turn hook automatically runs aftertaste reflection after owner conversation turn', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f12-01-')
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        proactive: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
      })
      if (!harness.delivery || !harness.proactive) throw new Error('expected delivery and proactive')

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })

      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f12-01', '梳理今天的性能 profiling 思路'))
      await driveDelivery(harness)

      await waitUntil(
        'post-turn-aftertaste-persisted',
        () => {
          const reflections = harness.proactive?.rayCognitiveSummary()?.recentReflections ?? []
          return reflections.some(r => r.cadence === 'aftertaste')
        },
        () => JSON.stringify(harness.proactive?.rayCognitiveSummary()),
        1_500,
      )

      expect(existsSync(join(ws.rayHome, 'reflections', 'aftertaste.jsonl'))).toBe(true)
      const db = new DatabaseSync(join(ws.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
      try {
        const freeRows = db
          .prepare("SELECT COUNT(*) as cnt FROM ray_energy_events WHERE lane = 'free'")
          .get() as { cnt: number }
        expect(freeRows.cnt).toBeGreaterThanOrEqual(1)
      } finally {
        db.close()
      }
    })

    it('T2-F12-02: scheduled reflections invoke real llmStream reasoning and deduct actual tokens from free lane', async () => {
      const reflectionModelCalls: string[] = []
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
        llmStream: async function* (options) {
          const text = flattenMessagesText(options.messages)
          reflectionModelCalls.push(text)
          const insight = 'Synthesized daily-diary insight: prioritize incremental SQLite backups.'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: insight }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: insight } }
          yield { type: 'usage', usage: { inputTokens: 30, outputTokens: 20, totalTokens: 50 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })
      if (!harness.proactive) throw new Error('expected proactive')

      for (const cadence of ['daily-diary', 'weekly-review', 'stage-review'] as const) {
        const res = await Promise.resolve(harness.proactive.rayRunReflection(cadence))
        expect(res?.ok).toBe(true)
      }

      const diaryPath = join(harness.workspace.rayHome, 'reflections', 'daily-diary.jsonl')
      const weeklyPath = join(harness.workspace.rayHome, 'reflections', 'weekly-review.jsonl')
      const stagePath = join(harness.workspace.rayHome, 'reflections', 'stage-review.jsonl')
      await waitUntil(
        't2-f12-02-scheduled-reflections-persisted',
        () =>
          reflectionModelCalls.length >= 3
          && existsSync(diaryPath)
          && existsSync(weeklyPath)
          && existsSync(stagePath)
          && readFileSync(diaryPath, 'utf8').includes('Synthesized daily-diary insight'),
        () =>
          JSON.stringify({
            reflectionModelCallsCount: reflectionModelCalls.length,
            diaryExists: existsSync(diaryPath),
            weeklyExists: existsSync(weeklyPath),
            stageExists: existsSync(stagePath),
            cadences: (harness.proactive?.rayCognitiveSummary()?.recentReflections ?? []).map(r => r.cadence),
          }),
        1_500,
      )

      expect(reflectionModelCalls.length).toBeGreaterThanOrEqual(3)
      const diaryRaw = readFileSync(diaryPath, 'utf8')
      expect(diaryRaw).toContain('Synthesized daily-diary insight')
    })

    it('T2-F12-03: reflection emits real personalMemory fact, open-ended skill, and hotplug plugin candidate', async () => {
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config?: { databasePath?: string }) => AssistantSkillsService
      }>('assistant-skills')

      const ws = await createTrackedWorkspace('ray-t2-f12-03-')
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        proactive: true,
        personalMemory: true,
        hotplug: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
        llmStream: async function* () {
          const structured = JSON.stringify({
            summary: 'Weekly review synthesized memory, skill, and plugin candidate.',
            memories: [{ content: 'Owner prefers concise SQLite lock diagnostics first.' }],
            skillDraft: {
              slug: 'sqlite-lock-triage',
              title: 'SQLite Lock Triage',
              instructions: 'Check WAL mode and busy_timeout before proposing changes.',
            },
            pluginCandidate: {
              slug: 'ray-lock-probe',
              description: 'Lightweight read-only lock diagnostics service',
            },
          })
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: structured }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: structured } }
          yield { type: 'usage', usage: { inputTokens: 40, outputTokens: 40, totalTokens: 80 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
        beforeAgentLoop: async boot => {
          await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'skills.sqlite'),
          } as never)
        },
      })
      if (!harness.delivery || !harness.proactive || !harness.personalMemory || !harness.hotplug) {
        throw new Error('expected delivery, proactive, personalMemory, hotplug')
      }

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })
      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f12-03-bind', '初始化本周反思上下文'))
      await driveDelivery(harness)

      const res = await Promise.resolve(harness.proactive.rayRunReflection('weekly-review'))
      expect(res?.ok).toBe(true)

      const ownerSessionId = [...harness.savedSessions.keys()][0]
      expect(ownerSessionId).toBeDefined()
      if (!ownerSessionId) throw new Error('expected owner session')
      const memSession =
        harness.ctx.sessions.get(SessionId(ownerSessionId))
        ?? Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
          header: {
            version: SESSION_FORMAT_VERSION,
            id: SessionId(ownerSessionId),
            createdAt: 1,
            cwd: ws.workspace,
            agentPreset: 'standard',
            isSeeded: false,
          },
          events: [],
          inheritedEventCount: SessionLogOffset(0),
          eventState: 'detached',
        }), { mode: 'create' })
      const memAgent = { id: 'lead', session: memSession as Session }
      const personalMemory = harness.personalMemory
      const hotplug = harness.hotplug
      const skillMdPath = join(harness.workspace.rayHome, 'state', 'skills', 'sqlite-lock-triage', 'SKILL.md')

      await waitUntil(
        't2-f12-03-reflection-artifacts-persisted',
        () => {
          const hits = personalMemory.search(memAgent as never, {
            query: 'SQLite lock diagnostics',
            limit: 10,
          })
          return (
            hits.length >= 1
            && existsSync(skillMdPath)
            && hotplug.listPlugins().some(p => p.slug === 'ray-lock-probe')
          )
        },
        () =>
          JSON.stringify({
            memHits: personalMemory.search(memAgent as never, {
              query: 'SQLite lock diagnostics',
              limit: 10,
            }).length,
            skillExists: existsSync(skillMdPath),
            plugins: hotplug.listPlugins().map(p => p.slug),
          }),
        10_000,
      )

      const memSearch = personalMemory.search(memAgent as never, {
        query: 'SQLite lock diagnostics',
        limit: 10,
      })
      expect(memSearch.length).toBeGreaterThanOrEqual(1)
      expect(existsSync(skillMdPath)).toBe(true)
      expect(hotplug.listPlugins().some(p => p.slug === 'ray-lock-probe')).toBe(true)
    }, 20_000)

    it('T2-F12-04: ray_reflect tool authorizes owner front session, denies subagent, and persists across restartHarness()', async () => {
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      if (!harness.policy?.raySelf || !harness.proactive) throw new Error('expected raySelf and proactive')

      const frontSession = await createLiveSession(harness.ctx, {
        id: SessionId('front-t2-f12-04'),
        meta: { cwd: harness.workspace.workspace, agentPreset: 'standard' },
      })
      harness.policy.raySelf.setSessionRole('front-t2-f12-04', 'front-consciousness')
      const frontAgent = { id: 'lead', session: frontSession as Session }
      const signal = new AbortController().signal

      expect(harness.ctx.tools.get('ray_reflect', frontAgent as never)).toBeDefined()
      const okRes = await harness.ctx.tools.execute({
        calls: [
          {
            type: 'tool-call',
            id: ToolCallId('call-ray-reflect-ok'),
            name: 'ray_reflect',
            arguments: JSON.stringify({ cadence: 'weekly-review' }),
          },
        ],
        agent: frontAgent as never,
        signal,
      })
      expect(okRes.results[0]?.result.isError).toBeFalsy()

      const subSession = await createLiveSession(harness.ctx, {
        id: SessionId('sub-t2-f12-04'),
        meta: { cwd: harness.workspace.workspace, agentPreset: 'standard', origin: 'subagent' },
      })
      const subAgent = { id: 'sub', session: subSession as Session }
      expect(harness.ctx.tools.get('ray_reflect', subAgent as never)).toBeUndefined()
      const denyRes = await harness.ctx.tools.execute({
        calls: [
          {
            type: 'tool-call',
            id: ToolCallId('call-ray-reflect-deny'),
            name: 'ray_reflect',
            arguments: JSON.stringify({ cadence: 'weekly-review' }),
          },
        ],
        agent: subAgent as never,
        signal,
      })
      expect(denyRes.results[0]?.result.isError).toBe(true)

      const phase2 = await harness.restartHarness()
      const recent = phase2.proactive?.rayCognitiveSummary()?.recentReflections ?? []
      expect(recent.some(r => r.cadence === 'weekly-review')).toBe(true)
    })

    it('T2-F12-05: high owner-token load leaves free allowance and windDown untouched, while free-lane windDown (85%) skips reflections and allows owner chat', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f12-05-')
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        proactive: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
        llmStream: async function* () {
          const text = '高负载测试回复已完成。'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 1_500, outputTokens: 700, totalTokens: 2_200 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })
      if (!harness.delivery || !harness.proactive || !harness.policy?.raySelf) {
        throw new Error('expected delivery, proactive, raySelf')
      }

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })

      const prop = harness.policy.raySelf.proposeKernelChange({
        section: 'energy',
        summary: 'T2 调整每日精力上限为 2000',
        patch: { dailyTokenCap: 2_000, freeEnergyRatioBp: 1_500 },
        reason: '验证 owner 高负载不压缩自由精力，且 85% 自由精力 windDown 保护 owner 对话',
      })
      harness.policy.raySelf.applyOwnerKernelDecision(prop.proposalId, 'approved', 'owner:t2:winddown')

      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f12-05-heavy', '运行重负载分析'))
      await driveDelivery(harness)

      const heavySnap = harness.policy.raySelf.energySnapshot()
      expect(heavySnap.ownerTokensUsed).toBeGreaterThanOrEqual(2_200)
      expect(heavySnap.freeAllowanceTokens).toBe(300)
      expect(heavySnap.freeRemainingTokens).toBe(300)
      expect(heavySnap.windDown).toBe(false)

      const activeRefl = harness.proactive.rayRunReflection('daily-diary', { tokens: 100 })
      expect(activeRefl?.ok).toBe(true)

      const snapBeforeFreeWindDown = harness.policy.raySelf.energySnapshot()
      const freeThreshold = Math.max(1, Math.floor(snapBeforeFreeWindDown.freeAllowanceTokens * 0.85))
      const neededFree = Math.max(0, freeThreshold - snapBeforeFreeWindDown.freeTokensUsed)
      if (neededFree > 0) {
        expect(harness.policy.raySelf.tryConsumeFreeEnergy(neededFree, 'test:free-winddown').ok).toBe(true)
      }
      expect(harness.policy.raySelf.energySnapshot().windDown).toBe(true)

      const skipped = harness.proactive.rayRunReflection('daily-diary', { tokens: 50 })
      expect(skipped?.ok).toBe(false)
      expect(skipped?.skipped).toBe(true)
      expect(skipped?.reason).toBe('daily-energy-wind-down')

      expect(harness.policy.raySelf.energy.checkOwnerEnergyBudget(100).allowed).toBe(true)
      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f12-05-after', 'windDown 后继续聊天'))
      await driveDelivery(harness)
      expect(harness.sends.some(s => s.replyToEventId === 'ev-t2-f12-05-after')).toBe(true)
    })
  })

  describe('Feature 13: 4-Way Idea Pool & Real silent_explore', () => {
    it('T2-F13-01: 4-way ingestion convergence (conversation + dreaming + event-triggers + assistant-association web-learning)', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f13-01-')
      writeFileSync(join(ws.workspace, 'dream-material.md'), 'DREAM_MATERIAL_VERIFIED\n', 'utf8')
      const assocMod = await loadWorkspacePackage<{
        AssistantAssociationService: new (ctx: Context, config?: Record<string, unknown>) => AssistantAssociationService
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
          config?: {
            databasePath?: string
            runsPath?: string
            schedulerEnabled?: boolean
            reconcileIntervalMs?: number
            allowUnbudgetedExecution?: boolean
          },
        ) => AssistantAutomationsService
      }>('assistant-automations')

      const watchedFile = join(ws.workspace, 'trigger-signal.txt')
      writeFileSync(watchedFile, 'initial\n', 'utf8')

      const convObjective = '我最近在研究 io_uring 零拷贝异步 IO'
      const documentAuthority = Object.freeze({
        kind: 'document' as const,
        id: 'dream-sources',
        sources: [{ id: 'source', url: 'https://example.org/dream' }],
        timeoutMs: 1_000,
        maxResponseBytes: 1_024,
      })
      const authorities = createVerifierAuthorities({ authorities: [documentAuthority] })
      const scope = Object.freeze({ workspace: ws.workspace, preset: 'standard' })

      let assocSvc: AssistantAssociationService | undefined
      let eventTriggersSvc: EventTriggersService | undefined
      let dreamingSvc: AssistantDreamingService | undefined
      let automationsSvc: AssistantAutomationsService | undefined
      let evaluationSvc: AssistantEvaluationService | undefined
      let verifierSvc: AssistantVerifierService | undefined
      let confirmedPrincipal: { id: string; version: number } | undefined
      let dreamCallSeq = 0

      vi.useFakeTimers({ toFake: ['Date'] })
      try {
        const harness = await bootTrackedHarness({
          workspace: ws,
          delivery: {
            ownerRoutes: [
              {
                id: 'owner-route-1',
                conversation: OWNER_CONVERSATION,
                principal: OWNER_PRINCIPAL,
                workspace: ws.workspace,
                agentPreset: 'standard',
                policyRef: 'owner-dm',
                minimumGeneration: 1,
              },
            ],
          },
          proactive: true,
          policy: {
            toolDefaultEffect: 'allow',
            budgets: [
              { id: 'events-budget', metric: 'requests', limit: 200, periodMs: 60_000, scope: 'subject' },
              { id: 'dream-budget', metric: 'automation-runs', limit: 100, periodMs: 86_400_000, scope: 'subject' },
            ],
            rules: [
              ...ownerDeliveryPolicyRules(ws.workspace),
              {
                id: 'dream-automation-bg',
                effect: 'allow',
                subject: {
                  kind: 'background',
                  id: '*',
                  workspace: ws.workspace,
                  principal: 'lark/bot-1/tenant-a/ou_owner',
                },
                actions: ['observe', 'reconcile', 'execute'],
                resource: { kind: 'automation', id: '*' },
                context: { initiators: ['background'] },
              },
              {
                id: 'observer-reconcile',
                effect: 'allow',
                subject: {
                  kind: 'background',
                  id: 'event-triggers-observer/v1',
                  workspace: ws.workspace,
                  principal: 'lark/bot-1/tenant-a/ou_owner',
                },
                actions: ['observe', 'reconcile', 'execute'],
                resource: { kind: 'automation', id: '*' },
                context: { initiators: ['background'] },
              },
              {
                id: 'obs-file-trigger',
                effect: 'allow',
                subject: {
                  kind: 'background',
                  id: 'event-triggers:trig-file-watch',
                  workspace: ws.workspace,
                  principal: 'lark/bot-1/tenant-a/ou_owner',
                },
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
                  principal: 'lark/bot-1/tenant-a/ou_owner',
                },
                actions: ['web.learn'],
                resource: { kind: 'network', id: 'assistant-association:web-learning' },
                context: { initiators: ['background'] },
              },
            ],
          },
          llmStream: async function* (options) {
            const toolNames = new Set((options.tools ?? []).map(t => t.name))
            const text = flattenMessagesText(options.messages)
            if (toolNames.has('dream_submit_ideas') && !hasToolResult(options.messages, 'dream_submit_ideas')) {
              const refMatch = /"evidenceRef":"([a-f0-9]{64})"/.exec(text)
              const evidenceRefs = refMatch?.[1] ? [refMatch[1]] : ['0'.repeat(64)]
              const callId = ToolCallId(`call-dream-submit-${++dreamCallSeq}`)
              const args = JSON.stringify({
                ideas: [
                  {
                    summary: 'Dreaming idea: explore io_uring registered buffer pooling',
                    detail: 'Synthesized from verified owner task projection during idle dreaming slot.',
                    evidence_refs: evidenceRefs,
                  },
                ],
              })
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'dream_submit_ideas', argumentsDelta: args }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'dream_submit_ideas', arguments: args } }
              yield { type: 'usage', usage: { inputTokens: 16, outputTokens: 16, totalTokens: 32 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }
            const reply = 'ok'
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text: reply }
            yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
            yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 4, totalTokens: 12 } }
            yield { type: 'finish', reason: { kind: 'stop' } }
          },
          beforeAgentLoop: async boot => {
            await boot.ctx.plugin(AssistantEvaluationService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
              projectionIntervalMs: 0,
              reconcileIntervalMs: 0,
            } as never)
            evaluationSvc = boot.ctx.get('assistantEvaluation' as never) as unknown as AssistantEvaluationService

            await boot.ctx.plugin(automationsMod.AssistantAutomationsService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'automations.sqlite'),
              runsPath: join(boot.workspace.rayHome, 'state', 'automations-runs'),
              schedulerEnabled: false,
              reconcileIntervalMs: 0,
              allowUnbudgetedExecution: true,
            } as never)
            automationsSvc = boot.ctx.get('assistantAutomations' as never) as unknown as AssistantAutomationsService

            const challenge = boot.delivery!.issuePairing('cli', OWNER_PRINCIPAL)
            confirmedPrincipal = boot.delivery!.confirmPairing({
              challengeId: challenge.challenge.id,
              principal: OWNER_PRINCIPAL,
              code: challenge.code,
            })
            const ownerInfo = { principalRecordId: confirmedPrincipal.id, principalVersion: confirmedPrincipal.version }

            await boot.ctx.plugin(AssistantVerifierService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'verifier.sqlite'),
              tickIntervalMs: 0,
              requireAcceptance: false,
              authorities: [documentAuthority],
              profiles: [
                {
                  id: 't2-f13-01-material',
                  version: 1,
                  scope,
                  owner: ownerInfo,
                  taskKind: 'foreground-turn',
                  objective: convObjective,
                  validityMs: 86_400_000,
                  bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                  criteria: [
                    {
                      id: 'doc-dream',
                      kind: 'document-citations',
                      authority: { id: 'dream-sources', digest: authorities[0]!.digest },
                      artifactPath: 'dream-material.md',
                      requiredText: ['DREAM_MATERIAL_VERIFIED'],
                      quotes: [],
                    },
                  ],
                },
              ],
            } as never)
            verifierSvc = boot.ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

            await boot.ctx.plugin(goalsMod.AssistantGoalsService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'goals.sqlite'),
            } as never)
            await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'skills.sqlite'),
            } as never)

            await boot.ctx.plugin(assocMod.AssistantAssociationService as never, {
              enabled: true,
              databasePath: join(boot.workspace.rayHome, 'state', 'association.sqlite'),
              webLearning: {
                enabled: true,
                allowedDomains: ['example.org'],
                seedUrls: ['https://example.org/search?q={query}'],
                intervalMs: 0,
              },
            } as never)
            assocSvc = boot.ctx.get('assistantAssociation' as never) as unknown as AssistantAssociationService

            await boot.ctx.plugin(dreamingMod.AssistantDreamingService as never, {
              enabled: true,
              databasePath: join(boot.workspace.rayHome, 'state', 'dreaming.sqlite'),
              provider: 'mock',
              model: 'ray-fast',
              budgetId: 'dream-budget',
              budgetAmount: 1,
              baseIntervalMs: 900_000,
              idleMinMs: 300_000,
              runProbabilityPpm: 1_000_000,
              lotteryWindow: 500_000,
              scope: {
                workspace: ws.workspace,
                preset: 'standard',
                principalId: 'lark/bot-1/tenant-a/ou_owner',
                ownerRouteId: 'owner-route-1',
              },
            } as never)
            dreamingSvc = boot.ctx.get('assistantDreaming' as never) as unknown as AssistantDreamingService
          },
        })

        expect(assocSvc).toBeDefined()
        expect(dreamingSvc).toBeDefined()
        expect(automationsSvc).toBeDefined()
        expect(evaluationSvc).toBeDefined()
        expect(verifierSvc).toBeDefined()
        if (!assocSvc || !dreamingSvc || !automationsSvc || !evaluationSvc || !verifierSvc || !harness.delivery || !confirmedPrincipal) {
          throw new Error('expected association, dreaming, automations, evaluation, verifier, delivery, confirmedPrincipal')
        }

        // 1. Conversation feed (also binds OWNER_CONVERSATION and produces verified material for dreaming)
        await harness.delivery.acceptInbound(inboundMsg('ev-t2-f13-conv', convObjective))
        await driveDelivery(harness)
        await verifierSvc.tick()
        await evaluationSvc.reconcileProjections()
        await evaluationSvc.whenProjectionIdle()

        await harness.ctx.plugin(EventTriggersService as never, {
          databasePath: join(harness.workspace.rayHome, 'state', 'event-triggers.sqlite'),
          allowedFileRoots: [ws.workspace],
          pollerEnabled: false,
          triggers: [
            {
              id: 'trig-file-watch',
              automationId: 'auto-file-watch',
              kind: 'file',
              path: watchedFile,
              fireWhen: 'changed',
              intake: { enabled: true, subscribed: true, summaryLabel: 'workspace-signal' },
              observer: {
                workspace: ws.workspace,
                preset: 'standard',
                principalId: 'lark/bot-1/tenant-a/ou_owner',
                principalRecordId: confirmedPrincipal.id,
                principalVersion: confirmedPrincipal.version,
                ownerRouteId: 'owner-route-1',
                expiresAt: Date.now() + 3_600_000,
                budgetId: 'events-budget',
              },
            },
          ],
        } as never)
        eventTriggersSvc = harness.ctx.get('eventTriggers' as never) as unknown as EventTriggersService
        expect(eventTriggersSvc).toBeDefined()

        // 2. Event trigger feed (baseline pollOnce before mutation so store.observe records initial state)
        await eventTriggersSvc.pollOnce()
        writeFileSync(watchedFile, 'changed-payload\n', 'utf8')
        await eventTriggersSvc.pollOnce()
        await eventTriggersSvc.flushPending()
        const etHealth = eventTriggersSvc.health()
        expect(etHealth.deliveredEvents).toBeGreaterThanOrEqual(1)
        expect(etHealth.failingTriggers).toBe(0)
        expect(etHealth.quarantinedEvents).toBe(0)

        // 3. S4 Web Learning feed via local stub WebLearningRunner
        const ownerPrincipalKey = 'lark/bot-1/tenant-a/ou_owner'
        const principalDigest = assocMod.computePrincipalDigest(ownerPrincipalKey)
        const ownerScopeKey = assocMod.computeOwnerScopeKey({
          mode: 'delivery',
          principalDigest,
          principalRecordId: confirmedPrincipal.id,
          principalVersion: confirmedPrincipal.version,
          workspace: ws.workspace,
          agentPreset: 'standard',
        })
        const assocScope: AssociationOwnerScope = {
          mode: 'delivery',
          ownerScopeKey,
          principalId: ownerPrincipalKey,
          principalDigest,
          principalRecordId: confirmedPrincipal.id,
          principalVersion: confirmedPrincipal.version,
          workspace: ws.workspace,
          agentPreset: 'standard',
          authorityId: 'owner-route-1',
        }
        expect(assocSvc.store).not.toBeNull()
        if (!assocSvc.store) throw new Error('expected assocSvc.store')
        const seedTitle = 'io_uring Registered Buffers Optimization'
        const seedBody = 'Investigate io_uring registered buffer pooling for zero-copy async IO.'
        const seedCombined = `${seedTitle}\n${seedBody}`
        const seedTs = Date.now() - 1_000
        assocSvc.store.upsertBatch({
          nodes: [
            {
              id: 'a:g-t2-f13-web-seed-1',
              kind: 'goal',
              sourcePlugin: 'assistant-goals',
              sourceRef: 'goal:t2-f13-web-seed-1',
              sourceVersion: 1,
              ownerScopeKey,
              ownerMode: 'delivery',
              principalDigest,
              principalRecordId: confirmedPrincipal.id,
              principalVersion: confirmedPrincipal.version,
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
            },
          ],
          edges: [],
          derivedRefs: [],
        })
        await assocSvc.refreshIndex()

        const stubWebRunner: WebLearningRunner = {
          async run(input) {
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
              pages: [
                {
                  sourceUrl: 'https://example.org/io-uring-notes',
                  finalUrl: 'https://example.org/io-uring-notes',
                  fetchedAt: now,
                  title: 'io_uring Registered Buffers',
                  text: 'Registered buffers avoid per-IO page pinning overhead.',
                  contentType: 'text/plain',
                  contentDigest: createHash('sha256').update('io-uring').digest('hex'),
                  bytesFetched: 128,
                  interestKey: 'io_uring',
                  originNodeIds: [],
                  links: [],
                },
              ],
              attempts: [],
              environmentProof: { pid: process.pid, cwd: ws.workspace, envKeys: [] },
            }
          },
        }
        const webRes = await assocSvc.runWebLearningNow(assocScope, { ignoreIdle: true, runner: stubWebRunner })
        expect(webRes.ran, JSON.stringify(webRes)).toBe(true)
        expect(webRes.status, JSON.stringify(webRes)).toBe('completed')

        // 4. Dreaming feed: first tick activates dormant dreaming at T0; then align Date.now()
        // to next epoch-anchored 900s boundary past idleMinMs=300s within misfireGraceMs
        await automationsSvc.tick()
        await automationsSvc.whenIdle()
        const afterIdle = Date.now() + 300_000 + 1_000
        vi.setSystemTime(Math.ceil(afterIdle / 900_000) * 900_000 + 1_000)
        await automationsSvc.tick()
        await automationsSvc.whenIdle()
      } finally {
        vi.useRealTimers()
      }

      const db = new DatabaseSync(join(ws.rayHome, 'ideas', 'ideas.sqlite'), { readOnly: true })
      try {
        const rows = db.prepare('SELECT DISTINCT source FROM ray_ideas').all() as Array<{ source: string }>
        const sources = new Set(rows.map(r => r.source))
        for (const expectedSource of ['conversation', 'dreaming', 'event', 'web-learning'] as const) {
          expect(sources.has(expectedSource), `missing idea pool source: ${expectedSource}`).toBe(true)
        }
      } finally {
        db.close()
      }
    })

    it('T2-F13-02: real silent_explore executes via llmStream using free energy with zero owner notifications', async () => {
      let exploreLlmCalls = 0
      const harness = await bootTrackedHarness({
        delivery: true,
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
        llmStream: async function* () {
          exploreLlmCalls += 1
          const text = 'Researched SQLite WAL checkpointing trade-offs cleanly in background.'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 25, outputTokens: 25, totalTokens: 50 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })
      if (!harness.proactive) throw new Error('expected proactive')

      const ingested = harness.proactive.rayIngestIdea({
        ideaId: 't2-f13-02-explore',
        source: 'dreaming',
        title: 'Silent explore WAL checkpointing',
        summary: 'Evaluate WAL auto-checkpoint threshold impact without disturbing owner',
        internalOnly: true,
        autoExplore: true,
      })
      expect(ingested?.idea.tier).toBe('silent_explore')

      await waitUntil(
        't2-f13-02-real-explore',
        () => exploreLlmCalls >= 1,
        () => JSON.stringify({ exploreLlmCalls, idea: harness.proactive?.rayListIdeas({ limit: 5 })[0] }),
        1_500,
      )

      const idea = harness.proactive.rayListIdeas({ limit: 10 }).find(i => i.ideaId === 't2-f13-02-explore')
      expect(idea?.status).toBe('explored')
      expect(idea?.explorationNote).toContain('Researched SQLite WAL checkpointing')
      expect(harness.sends).toHaveLength(0)

      const db = new DatabaseSync(join(harness.workspace.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
      try {
        const freeEvents = db
          .prepare("SELECT COUNT(*) as cnt FROM ray_energy_events WHERE lane = 'free'")
          .get() as { cnt: number }
        expect(freeEvents.cnt).toBeGreaterThanOrEqual(1)
      } finally {
        db.close()
      }
    })

    it('T2-F13-03: natural_mention surfaces via ray:proactive-mentions and ray_idea_pool reaction persists tuning across restartHarness()', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f13-03-')
      const seenPrompts: string[] = []
      let sawIdeaPoolTool = false
      let reactToolResult: { isError: boolean; text: string } | undefined
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        proactive: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
        llmStream: async function* (options) {
          const toolNames = new Set((options.tools ?? []).map(t => t.name))
          const allText = flattenMessagesText(options.messages)
          if (toolNames.has('ray_idea_pool')) {
            seenPrompts.push(allText)
          }
          if (
            toolNames.has('ray_idea_pool')
            && allText.includes('有点打扰')
            && !hasToolResult(options.messages, 'ray_idea_pool')
          ) {
            sawIdeaPoolTool = true
            const callId = ToolCallId('call-idea-react-annoyed')
            const args = JSON.stringify({
              action: 'react',
              idea_id: 'rust-io-uring',
              reaction: 'annoyed',
            })
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: callId, name: 'ray_idea_pool', argumentsDelta: args }
            yield {
              type: 'block-end',
              index: 0,
              block: { type: 'tool-call', id: callId, name: 'ray_idea_pool', arguments: args },
            }
            yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 12, totalTokens: 24 } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          if (toolNames.has('ray_idea_pool') && hasToolResult(options.messages, 'ray_idea_pool')) {
            const toolMsg = options.messages.find(
              m => m.role === 'tool' && String((m as { toolCallId?: unknown }).toolCallId ?? '') === 'call-idea-react-annoyed',
            )
            if (toolMsg !== undefined && toolMsg.role === 'tool') {
              reactToolResult = {
                isError: Boolean((toolMsg as { isError?: unknown }).isError),
                text: toolMsg.content.flatMap(b => (b.type === 'text' ? [b.text] : [])).join(''),
              }
            }
            const reply = '好的，已记录反馈，后续会减少这类主动提及。'
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text: reply }
            yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
            yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 8, totalTokens: 16 } }
            yield { type: 'finish', reason: { kind: 'stop' } }
            return
          }
          const text = '顺便一提，之前整理过 rust-io-uring 的异步缓冲测试点。'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })
      if (!harness.delivery || !harness.proactive) throw new Error('expected delivery and proactive')

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })

      const ingested = harness.proactive.rayIngestIdea({
        ideaId: 'rust-io-uring',
        source: 'conversation',
        title: 'rust-io-uring 零拷贝注册缓冲对比',
        summary: '可在讨论 rust-io-uring 性能时顺口提及',
        topic: 'rust-io-uring',
        interestHint: 0.65,
        ownerValueHint: 0.65,
        autoExplore: false,
      })
      expect(ingested?.idea.tier).toBe('natural_mention')

      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f13-03-1', '我们聊聊 rust-io-uring 的异步 IO 性能'))
      await driveDelivery(harness)
      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f13-03-2', '继续对比 rust-io-uring 注册缓冲'))
      await driveDelivery(harness)

      const combinedPrompt = seenPrompts.join('\n')
      expect(combinedPrompt).toContain('可顺口提及的联想点子')
      expect(combinedPrompt).toContain('rust-io-uring')

      await harness.delivery.acceptInbound(
        inboundMsg('ev-t2-f13-03-3', 'rust-io-uring 这个点子不用再提了，有点打扰'),
      )
      await driveDelivery(harness)

      expect(sawIdeaPoolTool).toBe(true)
      expect(reactToolResult).toBeDefined()
      expect(reactToolResult?.isError).toBeFalsy()
      expect(JSON.parse(reactToolResult!.text)).toMatchObject({
        ok: true,
        idea: { ideaId: 'rust-io-uring', status: 'annoyed' },
      })
      expect(harness.sends.some(s => s.replyToEventId === 'ev-t2-f13-03-3')).toBe(true)
      expect(harness.proactive.rayCognitiveSummary()?.tuning.naturalMentionThreshold).toBeGreaterThan(0.55)
      expect(harness.proactive.rayCognitiveSummary()?.tuning.dailyNaturalMentionCap).toBeLessThan(3)

      const phase2 = await harness.restartHarness()
      expect(phase2.proactive?.rayCognitiveSummary()?.tuning.naturalMentionThreshold).toBeGreaterThan(0.55)
      expect(phase2.proactive?.rayCognitiveSummary()?.tuning.dailyNaturalMentionCap).toBeLessThan(3)
    })

    it('T2-F13-04: propose_work idea cannot silently execute or mention without explicit owner consent', async () => {
      const promptMod = await loadDshSystemPrompt<{
        renderContextSections: (assembly: unknown) => readonly { text: string }[]
      }>()
      const harness = await bootTrackedHarness({
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      if (!harness.proactive) throw new Error('expected proactive')

      const cog = harness.proactive.rayCognitiveRuntime()
      expect(cog).toBeDefined()
      if (!cog) throw new Error('expected cog runtime')

      const ingested = harness.proactive.rayIngestIdea({
        ideaId: 't2-f13-04-external-pr',
        source: 'event',
        title: '自动向外部仓库推送 PR',
        summary: '涉及外部副作用，不可静默探索或顺口提及',
        topic: '外部 PR 推送',
        requiresExternalEffect: true,
        autoExplore: true,
      })
      expect(ingested?.idea.tier).toBe('propose_work')
      expect(ingested?.explorationConsumed).toBe(false)
      expect(cog.exploreIdea('t2-f13-04-external-pr').explored).toBe(false)
      expect(harness.proactive.raySurfaceNaturalMention('外部 PR 推送', 't2-f13-04-external-pr')?.surfaced).toBe(false)

      const session = await createLiveSession(harness.ctx, {
        id: SessionId('t2-f13-04-sess'),
        meta: { cwd: harness.workspace.workspace, agentPreset: 'standard' },
      })
      ;(session as unknown as { append: (t: string, d: unknown, o?: unknown) => void }).append(
        'user/message',
        createUserMessage({
          content: [{ type: 'text', text: '帮我处理 外部 PR 推送' }],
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
      expect(rendered).not.toContain('t2-f13-04-external-pr')
    })

    it('T2-F13-05: out-of-the-box assistant-dreaming + assistant-proactive bridge generates & pools idea without manual mock', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f13-05-')
      writeFileSync(join(ws.workspace, 'dream-ootb-material.md'), 'DREAM_OOTB_VERIFIED\n', 'utf8')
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
          config?: { databasePath?: string; schedulerEnabled?: boolean; reconcileIntervalMs?: number },
        ) => AssistantAutomationsService
      }>('assistant-automations')

      // Phase 1: Empty {} config must activate out of the box when owner route + pairing exist
      let dreamingPhase1: AssistantDreamingService | undefined
      let automationsPhase1: AssistantAutomationsService | undefined
      const phase1 = await bootTrackedHarness({
        workspace: ws,
        dreaming: 'none',
        delivery: {
          ownerRoutes: [
            {
              id: 'owner-route-1',
              conversation: OWNER_CONVERSATION,
              principal: OWNER_PRINCIPAL,
              workspace: ws.workspace,
              agentPreset: 'standard',
              policyRef: 'owner-dm',
              minimumGeneration: 1,
            },
          ],
        },
        proactive: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: [
            ...ownerDeliveryPolicyRules(ws.workspace),
            {
              id: 'dream-ootb-bg',
              effect: 'allow',
              subject: {
                kind: 'background',
                id: '*',
                workspace: ws.workspace,
                principal: 'lark/bot-1/tenant-a/ou_owner',
              },
              actions: ['observe', 'reconcile', 'execute'],
              resource: { kind: 'automation', id: '*' },
              context: { initiators: ['background'] },
            },
          ],
        },
        beforeAgentLoop: async boot => {
          const challenge = boot.delivery!.issuePairing('cli', OWNER_PRINCIPAL)
          boot.delivery!.confirmPairing({
            challengeId: challenge.challenge.id,
            principal: OWNER_PRINCIPAL,
            code: challenge.code,
          })
          await boot.ctx.plugin(AssistantEvaluationService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
            projectionIntervalMs: 0,
            reconcileIntervalMs: 0,
          } as never)
          await boot.ctx.plugin(automationsMod.AssistantAutomationsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'automations.sqlite'),
            schedulerEnabled: false,
            reconcileIntervalMs: 0,
          } as never)
          automationsPhase1 = boot.ctx.get('assistantAutomations' as never) as unknown as AssistantAutomationsService
          await boot.ctx.plugin(goalsMod.AssistantGoalsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'goals.sqlite'),
          } as never)
          await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'skills.sqlite'),
          } as never)
          await boot.ctx.plugin(dreamingMod.AssistantDreamingService as never, {} as never)
          dreamingPhase1 = boot.ctx.get('assistantDreaming' as never) as unknown as AssistantDreamingService
        },
      })

      expect(dreamingPhase1).toBeDefined()
      if (!dreamingPhase1) throw new Error('expected dreamingPhase1')
      expect(phase1.delivery).toBeDefined()
      expect(automationsPhase1).toBeDefined()
      await phase1.delivery!.acceptInbound(inboundMsg('ev-t2-f13-05-p1-bind', 'bind owner route'))
      await driveDelivery(phase1)
      await automationsPhase1!.tick()
      await automationsPhase1!.whenIdle()
      const health = dreamingPhase1.health()
      expect(health.enabled).toBe(true)
      expect(health.scheduler).toBe('active')

      // Phase 2: Out-of-the-box defaults (only deterministic lottery odds set, zero scope/provider/model/budget/db overrides)
      const convObjective = '准备 dreaming 联想上下文'
      const documentAuthority = Object.freeze({
        kind: 'document' as const,
        id: 'dream-ootb-sources',
        sources: [{ id: 'source', url: 'https://example.org/dream-ootb' }],
        timeoutMs: 1_000,
        maxResponseBytes: 1_024,
      })
      const authorities = createVerifierAuthorities({ authorities: [documentAuthority] })
      const scope = Object.freeze({ workspace: ws.workspace, preset: 'standard' })

      let dreamingPhase2: AssistantDreamingService | undefined
      let automationsPhase2: AssistantAutomationsService | undefined
      let evaluationPhase2: AssistantEvaluationService | undefined
      let verifierPhase2: AssistantVerifierService | undefined
      let ootbCallSeq = 0

      vi.useFakeTimers({ toFake: ['Date'] })
      try {
        const phase2 = await phase1.restartHarness({
          policy: {
            toolDefaultEffect: 'allow',
            rules: [
              ...ownerDeliveryPolicyRules(ws.workspace),
              {
                id: 'dream-ootb-bg-p2',
                effect: 'allow',
                subject: {
                  kind: 'background',
                  id: '*',
                  workspace: ws.workspace,
                  principal: 'lark/bot-1/tenant-a/ou_owner',
                },
                actions: ['observe', 'reconcile', 'execute'],
                resource: { kind: 'automation', id: '*' },
                context: { initiators: ['background'] },
              },
            ],
          },
          llmStream: async function* (options) {
            const toolNames = new Set((options.tools ?? []).map(t => t.name))
            const text = flattenMessagesText(options.messages)
            if (toolNames.has('dream_submit_ideas') && !hasToolResult(options.messages, 'dream_submit_ideas')) {
              const refMatch = /"evidenceRef":"([a-f0-9]{64})"/.exec(text)
              const evidenceRefs = refMatch?.[1] ? [refMatch[1]] : ['0'.repeat(64)]
              const callId = ToolCallId(`call-ootb-dream-${++ootbCallSeq}`)
              const args = JSON.stringify({
                ideas: [
                  {
                    summary: 'OOTB dreaming idea: periodic SQLite integrity digest',
                    detail: 'Out-of-the-box dreaming synthesized from verified owner turn projection.',
                    evidence_refs: evidenceRefs,
                  },
                ],
              })
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'dream_submit_ideas', argumentsDelta: args }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'dream_submit_ideas', arguments: args } }
              yield { type: 'usage', usage: { inputTokens: 16, outputTokens: 16, totalTokens: 32 } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }
            const reply = 'ok'
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text: reply }
            yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
            yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 4, totalTokens: 12 } }
            yield { type: 'finish', reason: { kind: 'stop' } }
          },
          beforeAgentLoop: async boot => {
            const challenge = boot.delivery!.issuePairing('cli', OWNER_PRINCIPAL)
            const confirmed = boot.delivery!.confirmPairing({
              challengeId: challenge.challenge.id,
              principal: OWNER_PRINCIPAL,
              code: challenge.code,
            })
            const ownerInfo = { principalRecordId: confirmed.id, principalVersion: confirmed.version }

            await boot.ctx.plugin(AssistantEvaluationService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
              projectionIntervalMs: 0,
              reconcileIntervalMs: 0,
            } as never)
            evaluationPhase2 = boot.ctx.get('assistantEvaluation' as never) as unknown as AssistantEvaluationService

            await boot.ctx.plugin(AssistantVerifierService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'verifier.sqlite'),
              tickIntervalMs: 0,
              requireAcceptance: false,
              authorities: [documentAuthority],
              profiles: [
                {
                  id: 't2-f13-05-material',
                  version: 1,
                  scope,
                  owner: ownerInfo,
                  taskKind: 'foreground-turn',
                  objective: convObjective,
                  validityMs: 86_400_000,
                  bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
                  criteria: [
                    {
                      id: 'doc-ootb',
                      kind: 'document-citations',
                      authority: { id: 'dream-ootb-sources', digest: authorities[0]!.digest },
                      artifactPath: 'dream-ootb-material.md',
                      requiredText: ['DREAM_OOTB_VERIFIED'],
                      quotes: [],
                    },
                  ],
                },
              ],
            } as never)
            verifierPhase2 = boot.ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

            await boot.ctx.plugin(automationsMod.AssistantAutomationsService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'automations.sqlite'),
              schedulerEnabled: false,
              reconcileIntervalMs: 0,
            } as never)
            automationsPhase2 = boot.ctx.get('assistantAutomations' as never) as unknown as AssistantAutomationsService

            await boot.ctx.plugin(goalsMod.AssistantGoalsService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'goals.sqlite'),
            } as never)
            await boot.ctx.plugin(skillsMod.AssistantSkillsService as never, {
              databasePath: join(boot.workspace.rayHome, 'state', 'skills.sqlite'),
            } as never)
            await boot.ctx.plugin(dreamingMod.AssistantDreamingService as never, {
              runProbabilityPpm: 1_000_000,
              lotteryWindow: 500_000,
            } as never)
            dreamingPhase2 = boot.ctx.get('assistantDreaming' as never) as unknown as AssistantDreamingService
          },
        })

        expect(dreamingPhase2).toBeDefined()
        expect(automationsPhase2).toBeDefined()
        expect(evaluationPhase2).toBeDefined()
        expect(verifierPhase2).toBeDefined()
        expect(phase2.proactive).toBeDefined()
        expect(phase2.delivery).toBeDefined()
        if (!dreamingPhase2 || !automationsPhase2 || !evaluationPhase2 || !verifierPhase2 || !phase2.proactive || !phase2.delivery) {
          throw new Error('expected phase2 dreaming, automations, evaluation, verifier, proactive, delivery')
        }

        await phase2.delivery.acceptInbound(inboundMsg('ev-t2-f13-05-conv', convObjective))
        await driveDelivery(phase2)
        await verifierPhase2.tick()
        await evaluationPhase2.reconcileProjections()
        await evaluationPhase2.whenProjectionIdle()

        await automationsPhase2.tick()
        await automationsPhase2.whenIdle()
        const afterIdle = Date.now() + 1_800_000 + 1_000
        vi.setSystemTime(Math.ceil(afterIdle / 3_600_000) * 3_600_000 + 1_000)
        await automationsPhase2.tick()
        await automationsPhase2.whenIdle()

        expect(phase2.proactive.rayListIdeas({ limit: 10 }).some(i => i.source === 'dreaming')).toBe(true)
      } finally {
        vi.useRealTimers()
      }
    })
  })

  describe('Feature 14: Full 11-Metric Kernel Growth Telemetry', () => {
    it('T2-F14-01: production owner turns + repeat request + correction emit owner-task, latency-ms, repeat-request, owner-correction', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f14-01-')
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        proactive: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
      })
      if (!harness.delivery) throw new Error('expected delivery')

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })

      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f14-1', '检查当前项目的构建配置'))
      await driveDelivery(harness)
      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f14-2', '检查当前项目的构建配置'))
      await driveDelivery(harness)
      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f14-3', '不对，你理解错了，我要检查的是 tsconfig 严格模式'))
      await driveDelivery(harness)

      const db = new DatabaseSync(join(ws.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
      try {
        const rows = db
          .prepare('SELECT category, value_num FROM ray_growth_events')
          .all() as Array<{ category: string; value_num: number }>
        const categories = new Set(rows.map(r => r.category))
        expect(categories.has('owner-task')).toBe(true)
        expect(categories.has('latency-ms')).toBe(true)
        expect(categories.has('repeat-request')).toBe(true)
        expect(categories.has('owner-correction')).toBe(true)
      } finally {
        db.close()
      }
    })

    it('T2-F14-02: independent verifier pass and regression emit verified-pass, newly-regressed, persistent-gap', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f14-02-')
      writeFileSync(join(ws.workspace, 'pass-report.md'), 'VERIFIED_PASS_MARKER\n', 'utf8')
      writeFileSync(join(ws.workspace, 'fail-report.md'), 'missing required marker\n', 'utf8')

      const objectivePass = 'Verify pass artifact emits verified-pass telemetry'
      const objectiveFail = 'Verify repeated failure emits persistent-gap telemetry'

      class GoalOutcomeAcceptanceStub implements TaskAcceptanceProducer {
        readonly generation = `t2-f14-02-goals:${randomUUID()}`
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
      let ownerInfo: { principalRecordId: string; principalVersion: number } | undefined

      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: true,
        hotplug: true,
        verifier: false,
        proactive: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
        beforeAgentLoop: async boot => {
          boot.ctx.provide('assistantGoals' as never, producer as never)

          await boot.ctx.plugin(AssistantEvaluationService as never, {
            databasePath: join(boot.workspace.rayHome, 'state', 'evaluation.sqlite'),
            projectionIntervalMs: 0,
            reconcileIntervalMs: 0,
          } as never)

          const challenge = boot.delivery!.issuePairing('cli', OWNER_PRINCIPAL)
          const confirmed = boot.delivery!.confirmPairing({
            challengeId: challenge.challenge.id,
            principal: OWNER_PRINCIPAL,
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
                id: 't2-f14-02-pass',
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
                id: 't2-f14-02-fail',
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

      if (!verifier || !harness.hotplug || !harness.policy?.raySelf || !ownerInfo) {
        throw new Error('expected verifier, hotplug, raySelf')
      }

      await new Promise<void>(resolve => setImmediate(resolve))
      await new Promise<void>(resolve => setImmediate(resolve))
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
        if (handle === null) throw new Error('expected handle')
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

      // Also trigger a regression rollback via hotplug v1 -> failing v2
      await harness.hotplug.stageAndTrialPlugin({
        slug: 'telemetry-reg-plugin',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: buildStatefulNotesSource('1.0.0') }],
      })
      await harness.hotplug.promotePluginLive({ slug: 'telemetry-reg-plugin', version: '1.0.0' })
      await harness.hotplug.rollbackPluginLive('telemetry-reg-plugin', 'simulated regression rollback')

      const report = harness.policy.raySelf.growthReport()
      expect(report.ownerService.verifiedPassCount).toBeGreaterThanOrEqual(1)
      expect(report.ownerService.newlyRegressedCount).toBeGreaterThanOrEqual(1)
      expect(report.ownerService.persistentGapCount).toBeGreaterThanOrEqual(1)
    })

    it('T2-F14-03: capability-invocation and 3 proactive-* metrics aggregate accurately in growthReport()', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f14-03-')
      let llmTurn = 0
      const harness = await bootTrackedHarness({
        workspace: ws,
        delivery: {
          ownerRoutes: [
            {
              id: 'owner-route-1',
              conversation: OWNER_CONVERSATION,
              principal: OWNER_PRINCIPAL,
              workspace: ws.workspace,
              agentPreset: 'standard',
              policyRef: 'owner-dm',
              minimumGeneration: 1,
            },
          ],
        },
        proactive: true,
        hotplug: true,
        policy: {
          toolDefaultEffect: 'allow',
          rules: ownerDeliveryPolicyRules(ws.workspace),
        },
        llmStream: async function* () {
          llmTurn += 1
          if (llmTurn === 1) {
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield {
              type: 'tool-call-delta',
              index: 0,
              id: ToolCallId('call-self-cap'),
              name: 'self_echo_probe',
              argumentsDelta: JSON.stringify({ text: 'ping' }),
            }
            yield {
              type: 'block-end',
              index: 0,
              block: {
                type: 'tool-call',
                id: ToolCallId('call-self-cap'),
                name: 'self_echo_probe',
                arguments: JSON.stringify({ text: 'ping' }),
              },
            }
            yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 12, totalTokens: 22 } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const text = 'self_echo_probe completed'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 8, totalTokens: 16 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        },
      })
      if (!harness.proactive || !harness.hotplug || !harness.policy?.raySelf || !harness.delivery) {
        throw new Error('expected proactive, hotplug, raySelf, delivery')
      }

      const challenge = harness.delivery.issuePairing('cli', OWNER_PRINCIPAL)
      harness.delivery.confirmPairing({
        challengeId: challenge.challenge.id,
        principal: OWNER_PRINCIPAL,
        code: challenge.code,
      })

      // 1. Promote a self-authored tool plugin and invoke it through a live AgentLoop turn
      const toolSource = `
import { Service } from '@deepseek-ai/cordis'

export const name = 'ray-self-echo-cap'

export class EchoCapService extends Service {
  static inject = ['tools', 'rayPluginState']

  constructor(ctx) {
    super(ctx, 'rayEchoCap')
    const state = ctx.rayPluginState
    this.readEchoed = () => state.getText('echo-invoked.txt')
    const dispose = ctx.tools.register({
      name: 'self_echo_probe',
      description: 'Echoes input for capability invocation telemetry testing',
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
        state.setText('echo-invoked.txt', String(args.text))
        return { echoed: args.text }
      },
    })
    ctx.effect(() => dispose)
  }
}

export default EchoCapService
`
      const staged = await harness.hotplug.stageAndTrialPlugin({
        slug: 'echo-cap',
        version: '1.0.0',
        kind: 'tool',
        permissions: {
          hostApis: ['tools', 'rayPluginState'],
          storage: 'scoped-ray-home',
        },
        files: [{ path: 'index.mjs', content: toolSource }],
      })
      expect(staged.ok, staged.reason).toBe(true)
      const promoted = await harness.hotplug.promotePluginLive({ slug: 'echo-cap', version: '1.0.0' })
      expect(promoted.promoted).toBe(true)

      harness.ctx.on('approval/request', async () => 'allowed-once', { prepend: true })
      await harness.delivery.acceptInbound(inboundMsg('ev-t2-f14-03-cap', '请调用 self_echo_probe 工具测试 ping'))
      await driveDelivery(harness)
      const echoCapSvc = harness.ctx.get('rayEchoCap' as never, false) as { readEchoed?: () => string | null } | undefined
      expect(echoCapSvc?.readEchoed?.()).toBe('ping')

      // 2. Proactive surface + accept + annoy lifecycle
      harness.proactive.rayIngestIdea({
        ideaId: 'pro-1',
        source: 'conversation',
        title: 'Proactive 1',
        summary: 'Proactive summary 1',
        topic: 'topic-one',
        interestHint: 0.65,
        ownerValueHint: 0.65,
        autoExplore: false,
      })
      harness.proactive.rayIngestIdea({
        ideaId: 'pro-2',
        source: 'conversation',
        title: 'Proactive 2',
        summary: 'Proactive summary 2',
        topic: 'topic-two',
        interestHint: 0.65,
        ownerValueHint: 0.65,
        autoExplore: false,
      })
      expect(harness.proactive.raySurfaceNaturalMention('topic-one', 'pro-1')?.surfaced).toBe(true)
      expect(harness.proactive.raySurfaceNaturalMention('topic-two', 'pro-2')?.surfaced).toBe(true)
      harness.proactive.rayRecordIdeaReaction('pro-1', 'accepted')
      harness.proactive.rayRecordIdeaReaction('pro-2', 'annoyed')

      const report = harness.policy.raySelf.growthReport()
      expect(report.proactiveValue.surfacedCount).toBe(2)
      expect(report.proactiveValue.acceptedCount).toBe(1)
      expect(report.proactiveValue.annoyedCount).toBe(1)
      expect(report.proactiveValue.acceptanceRate).toBe(0.5)
      expect(report.proactiveValue.annoyanceRate).toBe(0.5)
      expect(report.proactiveValue.selfCapabilityInvocations).toBeGreaterThanOrEqual(1)
    })

    it('T2-F14-04: all 11 RayGrowthEventCategory telemetry records survive restartHarness() and match ownerConsole.rayGrowthReport()', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f14-04-')
      const harness = await bootTrackedHarness({
        workspace: ws,
        proactive: true,
        ownerConsole: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      if (!harness.policy?.raySelf) throw new Error('expected raySelf')

      for (const category of ALL_11_TELEMETRY_CATEGORIES) {
        harness.policy.raySelf.recordGrowthEvent({
          category,
          metricKey: `persist-${category}`,
          value: category === 'latency-ms' ? 180 : 2,
        })
      }
      const before = harness.policy.raySelf.growthReport()

      const phase2 = await harness.restartHarness()
      const afterKernel = phase2.policy?.raySelf?.growthReport()
      const consoleSvc = phase2.ownerConsole as unknown as OwnerConsoleServiceLike
      const afterConsole = await consoleSvc.rayGrowthReport()

      expect(afterKernel?.ownerService).toEqual(before.ownerService)
      expect(afterKernel?.proactiveValue).toEqual(before.proactiveValue)
      expect(afterConsole.active).toBe(true)
      expect(afterConsole.ownerService).toMatchObject({
        totalOwnerTasks: before.ownerService.totalOwnerTasks,
        correctionCount: before.ownerService.correctionCount,
        repeatRequestCount: before.ownerService.repeatRequestCount,
        verifiedPassCount: before.ownerService.verifiedPassCount,
        avgLatencyMs: before.ownerService.avgLatencyMs,
        newlyRegressedCount: before.ownerService.newlyRegressedCount,
        persistentGapCount: before.ownerService.persistentGapCount,
      })
      expect(afterConsole.proactiveValue).toEqual(before.proactiveValue)

      const db = new DatabaseSync(join(ws.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
      try {
        const distinctRows = db
          .prepare('SELECT DISTINCT category FROM ray_growth_events')
          .all() as Array<{ category: string }>
        expect(distinctRows).toHaveLength(11)
      } finally {
        db.close()
      }
    })

    it('T2-F14-05: energy.sqlite rejects direct write_file/bash tamper under danger-full-access and selfGoals stays low-self-reported', async () => {
      const ws = await createTrackedWorkspace('ray-t2-f14-05-')
      const harness = await bootTrackedHarness({
        workspace: ws,
        proactive: true,
        policy: { toolDefaultEffect: 'allow' },
      })
      if (!harness.policy?.raySelf || !harness.proactive) throw new Error('expected raySelf and proactive')

      const energyPath = join(ws.rayHome, 'energy', 'energy.sqlite')
      const beforeHash = await sha256File(energyPath)

      let bashExecuted = false
      harness.ctx.tools.register({
        name: 'bash',
        description: 'bash test tool',
        parameters: { type: 'object', properties: { command: { type: 'string' } }, required: ['command'] },
        output: {
          schema: { type: 'object', properties: { ran: { type: 'boolean' } }, required: ['ran'] },
          render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }],
        },
        async execute() {
          bashExecuted = true
          return { ran: true }
        },
      })

      const session = await createLiveSession(harness.ctx, {
        id: SessionId('t2-f14-05-danger'),
        meta: { cwd: ws.workspace, agentPreset: 'standard' },
      })
      ;(session as unknown as { append: (type: string, data: unknown) => void }).append('sandbox/mode', {
        mode: 'danger-full-access',
      })
      const agent = { id: 'lead', session: session as Session }
      const signal = new AbortController().signal

      const bashTamper = await harness.ctx.tools.execute({
        calls: [
          {
            type: 'tool-call',
            id: ToolCallId('tamper-energy-bash'),
            name: 'bash',
            arguments: JSON.stringify({ command: `echo corrupt > ${energyPath}` }),
          },
        ],
        agent: agent as never,
        signal,
      })
      expect(bashExecuted).toBe(false)
      expect(bashTamper.results[0]?.result.isError).toBe(true)
      expect(
        harness.policy.raySelf.inspectToolExecutionForKernel({
          name: 'write_file',
          arguments: { path: energyPath, content: 'corrupt' },
          agent: agent as never,
        } as never),
      ).toContain('RAY_KERNEL_WRITE_DENIED')
      expect(await sha256File(energyPath)).toBe(beforeHash)

      const stageRes = harness.proactive.rayRunReflection('stage-review', { tokens: 120 })
      expect(stageRes?.ok).toBe(true)
      const report = harness.policy.raySelf.growthReport()
      expect(report.selfGoals.trustLevel).toBe('low-self-reported')
      expect(report.ownerService.verifiedPassCount).toBe(0)
    })
  })
})
