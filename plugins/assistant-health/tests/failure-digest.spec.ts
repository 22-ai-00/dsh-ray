import { Context } from '@deepseek-ai/cordis'
import { describe, expect, test } from 'vitest'
import { AssistantHealthService, buildBackgroundFailureDigest, type AssistantHealthReport } from '../src/service.ts'

describe('background failure digest', () => {
  test('returns undefined when all background subsystems are healthy', () => {
    const healthyReport: AssistantHealthReport = {
      ready: true,
      severity: 'healthy',
      generatedAt: 1_000,
      providers: [
        {
          id: 'assistantAutomations',
          status: 'ready',
          metrics: { activeAutomations: 2, pausedAutomations: 0, pendingTasks: 0, runningTasks: 0, failedRuns: 0, unknownRuns: 0, pendingEvaluations: 0, retryingEvaluations: 0, failedEvaluationAttempts: 0, deadLetterEvaluations: 0, oldestPendingEvaluationAt: 0, openCircuits: 0 },
        },
        {
          id: 'assistantDreaming',
          status: 'ready',
          metrics: { enabled: true, scheduler: 'active', runs: 2, ideas: 1, recorded: 1 },
        },
        {
          id: 'assistantProactive',
          status: 'ready',
          metrics: { enabled: true, registered: true, readiness: 'registered', consecutiveFailures: 0, callsInWindow: 1, budgetExhausted: false, hasError: false },
        },
      ],
      assessments: [],
      warnings: [],
    }
    expect(buildBackgroundFailureDigest(healthyReport)).toBeUndefined()
  })

  test('summarizes circuit-open, dreaming scheduler unavailability, and actionable dead-letters with stable fingerprint', () => {
    const report: AssistantHealthReport = {
      ready: true,
      severity: 'unhealthy',
      generatedAt: 2_000,
      providers: [
        {
          id: 'assistantAutomations',
          status: 'ready',
          metrics: { activeAutomations: 2, pausedAutomations: 0, pendingTasks: 0, runningTasks: 0, failedRuns: 3, unknownRuns: 0, pendingEvaluations: 0, retryingEvaluations: 0, failedEvaluationAttempts: 0, deadLetterEvaluations: 0, oldestPendingEvaluationAt: 0, openCircuits: 2 },
        },
        {
          id: 'assistantProactive',
          status: 'ready',
          metrics: { enabled: true, registered: true, readiness: 'degraded', consecutiveFailures: 4, callsInWindow: 4, budgetExhausted: false, hasError: true },
        },
        {
          id: 'assistantDreaming',
          status: 'ready',
          metrics: { enabled: true, scheduler: 'unavailable', runs: 0, ideas: 0, recorded: 0 },
        },
        {
          id: 'assistantDelivery',
          status: 'ready',
          metrics: { pendingInbox: 0, deadLetterInbox: 1, pendingOutbox: 0, deadLetterOutbox: 0, unknownOutbox: 0, adapters: 1, actionableDeadLetterInbox: 1, actionableDeadLetterOutbox: 0 },
        },
      ],
      assessments: [],
      warnings: [],
    }
    const digest = buildBackgroundFailureDigest(report)
    expect(digest).toBeDefined()
    expect(digest!.severity).toBe('unhealthy')
    expect(digest!.items.map(i => i.code)).toEqual([
      'circuit-open',
      'proactive-circuit-open',
      'dreaming-scheduler-unavailable',
      'delivery-actionable-dead-letter',
    ])
    expect(digest!.text).toContain('circuit-open')
    expect(digest!.text).toContain('dreaming')
    expect(digest!.fingerprint).toMatch(/^[a-f0-9]{16}$/u)

    // Identical failure classes produce the exact same fingerprint regardless of timestamps
    const second = buildBackgroundFailureDigest({ ...report, generatedAt: 9_999 })
    expect(second?.fingerprint).toBe(digest!.fingerprint)
  })

  test('AssistantHealthService.collectBackgroundFailureDigest reads live Cordis providers', async () => {
    const ctx = new Context()
    ctx.provide('assistantPolicy' as never, {
      health: () => ({ emergencyStop: false, lastAuditSequence: 1 }),
      authorizeAgent: () => ({ effect: 'allow', reasonCode: 'ok' }),
      authorize: () => ({ effect: 'allow', reasonCode: 'ok' }),
    } as never)
    ctx.provide('assistantAutomations' as never, {
      health: () => ({
        activeAutomations: 1, pausedAutomations: 0, pendingTasks: 0, runningTasks: 0,
        failedRuns: 2, unknownRuns: 0, pendingEvaluations: 0, retryingEvaluations: 0,
        failedEvaluationAttempts: 0, deadLetterEvaluations: 0, oldestPendingEvaluationAt: 0,
        openCircuits: 1,
      }),
    } as never)
    const health = new AssistantHealthService(ctx, { requiredProviders: ['assistantPolicy'] })
    const digest = health.collectBackgroundFailureDigest()
    expect(digest?.items).toHaveLength(1)
    expect(digest?.items[0]?.code).toBe('circuit-open')
    await ctx.fiber.dispose()
  })
})
