import { Service, type Context } from '@deepseek-ai/cordis'
import { resolveConfiguredRayHome } from '@dsh-ray/assistant-growth-contract'
import type {} from '@dsh-ray/personal-memory'
import { AutonomousLocalLearningRuntime } from './autonomous-local.js'
import {
  Config,
  DEFAULT_LEARNING_OPERATIONAL_CONFIG,
  parseLearningServiceConfig,
  resolveAutonomousLocalConfig,
  validateLearningConfig,
} from './config.js'
import { MemoryLearningRuntime } from './runtime.js'
import { runNativeMemoryExtraction } from './extractor.js'
import type {
  DormantLearningServiceConfig,
  LearningServiceConfig,
  LearningState,
} from './types.js'
import { version } from './version.js'

declare module '@deepseek-ai/cordis' {
  interface Context { assistantMemoryLearning: AssistantMemoryLearningService }
}
const ZERO_COUNTS: Readonly<Record<LearningState, number>> = Object.freeze({
  pending: 0,
  queued: 0,
  running: 0,
  unknown: 0,
  adopted: 0,
  rejected: 0,
  noop: 0,
  failed: 0,
  superseded: 0,
})
function isDormantConfig(value: unknown): value is DormantLearningServiceConfig {
  return value !== null && typeof value === 'object' && 'configured' in value && (value as { configured?: unknown }).configured === false
}
function unwrapService<T>(value: T): T {
  if (value !== null && typeof value === 'object') {
    const orig = (value as Record<symbol, unknown>)[Symbol.for('cordis.original')]
    if (orig !== undefined) return orig as T
  }
  return value
}
export const name = 'dsh-ray-assistant-memory-learning'
export { Config, DEFAULT_LEARNING_OPERATIONAL_CONFIG, resolveAutonomousLocalConfig, version, validateLearningConfig }
export type {
  AutonomousExtractionOperation,
  AutonomousExtractionResult,
  AutonomousLocalLearningConfig,
  DormantLearningServiceConfig,
  LearningConfig,
  LearningConfigInput,
  LearningServiceConfig,
} from './types.js'
export class AssistantMemoryLearningService extends Service {
  static inject = ['assistantDelivery', 'assistantEvaluation', 'assistantAutomations', 'personalMemory',
    'assistantVerifier', 'assistantPolicy', 'agents', 'sessions', 'tools', 'llm', 'systemPrompt']
  static Config = Config
  private runtime: MemoryLearningRuntime | undefined
  private autonomousRuntime: AutonomousLocalLearningRuntime | undefined
  private readonly enabled: boolean
  private readonly configured: boolean
  constructor(ctx: Context, input: LearningServiceConfig = {}) {
    const parsed = parseLearningServiceConfig(input)
    super(ctx, 'assistantMemoryLearning')
    if (isDormantConfig(parsed)) {
      if (!parsed.enabled) {
        this.enabled = false
        this.configured = false
        return
      }
      const policy = unwrapService(ctx.get('assistantPolicy' as never, false)) as {
        raySelf?: { rayHome?: string }
        rayHomeDir?: () => string | undefined
      } | undefined
      const rayHome = policy?.raySelf !== undefined
        ? (policy.rayHomeDir?.() ?? policy.raySelf.rayHome ?? resolveConfiguredRayHome(undefined))
        : undefined
      if (policy?.raySelf !== undefined && rayHome) {
        const localConfig = resolveAutonomousLocalConfig({
          rayHome,
          workItemExperiences: parsed.workItemExperiences,
        })
        this.enabled = true
        this.configured = true
        ctx.effect(() => {
          const runtime = new AutonomousLocalLearningRuntime(ctx, localConfig)
          runtime.start()
          this.autonomousRuntime = runtime
          return async () => {
            this.autonomousRuntime = undefined
            await runtime.close()
          }
        }, 'assistant-memory-learning.autonomous-local')
        return
      }
      this.enabled = parsed.enabled
      this.configured = false
      return
    }
    if ('enabled' in parsed && parsed.enabled === false) {
      this.enabled = false
      this.configured = true
      return
    }
    const config = validateLearningConfig(parsed)
    this.enabled = true
    this.configured = true
    ctx.effect(() => {
      const runtime = new MemoryLearningRuntime(config, { delivery: ctx.assistantDelivery, evaluation: ctx.assistantEvaluation,
        automations: ctx.assistantAutomations, memory: ctx.personalMemory, verifier: ctx.assistantVerifier,
        policy: ctx.assistantPolicy, extract: request => runNativeMemoryExtraction(ctx, request) })
      runtime.start(); this.runtime = runtime
      return async () => { this.runtime = undefined; await runtime.close() }
    }, 'assistant-memory-learning.runtime')
  }
  health() {
    if (this.autonomousRuntime) {
      return {
        configured: true,
        ...this.autonomousRuntime.health(),
      }
    }
    if (!this.runtime) {
      return {
        enabled: this.enabled,
        configured: this.configured,
        connected: false,
        lastScanAt: null,
        lastError: null,
        counts: { ...ZERO_COUNTS },
        remainingExtractions: 0,
        available: false,
      }
    }
    return {
      configured: true,
      ...this.runtime.health(),
    }
  }
}
export function apply(ctx: Context, config: LearningServiceConfig = {}): void { new AssistantMemoryLearningService(ctx, config) }
export default { name, Config, inject: AssistantMemoryLearningService.inject, apply, version }
