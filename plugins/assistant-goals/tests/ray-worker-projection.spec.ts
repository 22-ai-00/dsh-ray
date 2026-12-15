import { Context } from '@deepseek-ai/cordis'
import { AgentRegistry } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import GoalService from '@deepseek-ai/dsh-goal'
import { LlmRuntime } from '@deepseek-ai/dsh-llm'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import { SessionProjectionRegistry } from '@deepseek-ai/dsh-session-projection'
import { SessionStore } from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantGoalsService } from '../src/service.js'
import { GoalStore } from '../src/store.js'

const cleanups: Array<() => Promise<void>> = []
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

describe('AssistantGoalsService.syncRayWorkerTicket projection', () => {
  test('mirrors worker ticket transitions with deterministic IDs and passes GoalStore schema validation on reopen', async () => {
    const root = await mkdtemp(join(tmpdir(), 'goal-ray-worker-sync-'))
    const dbPath = join(root, 'goals.sqlite')
    const ctx = new Context()
    cleanups.push(async () => {
      await ctx.fiber.dispose()
      await rm(root, { recursive: true, force: true })
    })

    await ctx.plugin(LlmRuntime)
    await ctx.plugin(SessionStore)
    await ctx.plugin(PersistedSessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt, { includeHarnessIdentity: false, includeRuntimeContext: true, personaPrefix: '' })
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AgentRegistry)
    await ctx.plugin(AgentLoop, { agents: [] })
    await ctx.plugin(GoalService)
    ctx.provide('assistantDelivery' as never, {
      preferencePrincipalForAgent: () => undefined,
      currentPreferenceTurn: () => undefined,
    } as never)
    ctx.provide('assistantPolicy' as never, { authorizeAgent: () => ({ effect: 'allow' }) } as never)
    await ctx.plugin(AssistantGoalsService, { databasePath: dbPath })

    const base = {
      ticketId: 'tkt_goal_alpha',
      sessionId: 'ray_worker_goal_alpha',
      title: 'Implement audit log migration',
      objective: 'Add strict schema migration and verify',
      principalId: 'lark:default:t:ou_owner',
      workspace: root,
      agentPreset: 'primary',
    }

    ctx.assistantGoals.syncRayWorkerTicket({ ...base, status: 'running', updatedAt: 1_700_000_001_000 })
    ctx.assistantGoals.syncRayWorkerTicket({
      ...base,
      status: 'handed_back',
      updatedAt: 1_700_000_002_000,
    })
    ctx.assistantGoals.syncRayWorkerTicket({
      ...base,
      status: 'completed',
      updatedAt: 1_700_000_003_000,
    })

    ctx.assistantGoals.syncRayWorkerTicket({
      ticketId: 'tkt_goal_beta',
      sessionId: 'ray_worker_goal_beta',
      title: 'Blocked task',
      objective: 'Investigate upstream outage',
      principalId: 'lark:default:t:ou_owner',
      workspace: root,
      agentPreset: 'primary',
      status: 'failed',
      updatedAt: 1_700_000_005_000,
    })

    await ctx.fiber.dispose()

    const store = new GoalStore(dbPath)
    try {
      const alphaScope = {
        principalId: 'lark:default:t:ou_owner',
        principalRecordId: 'lark:default:t:ou_owner',
        principalVersion: 1,
        workspace: root,
        preset: 'primary',
      }
      const listed = store.list(alphaScope)
      expect(listed).toHaveLength(2)
      const alpha = listed.find(g => g.native.goalId === 'tkt_goal_alpha')
      const beta = listed.find(g => g.native.goalId === 'tkt_goal_beta')
      expect(alpha?.native.phase).toBe('complete')
      expect(alpha?.native.revision).toBeGreaterThanOrEqual(3)
      expect(alpha?.native.sessionId).toBe('ray_worker_goal_alpha')
      expect(beta?.native.phase).toBe('blocked')
    } finally {
      store.close()
    }
  })
})
