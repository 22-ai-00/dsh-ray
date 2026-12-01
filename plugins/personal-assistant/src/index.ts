import type { Context, Fiber } from '@deepseek-ai/cordis'
import Schema from '@deepseek-ai/schemastery'
import { AssistantAutomationsService, type Config as AutomationsConfig } from '@dsh-ray/assistant-automations'
import { installRayHostKernelIsolation } from '@dsh-ray/assistant-isolation'
import {
  AssistantPolicyService,
  requiresAssistantPolicyRestart,
  type Config as PolicyConfig,
} from '@dsh-ray/assistant-policy'
import { PersonalMemoryService, type Config as MemoryConfig } from '@dsh-ray/personal-memory'
import { PersonalWikiService, type Config as WikiConfig } from '@dsh-ray/personal-wiki'
import { version } from './version.js'

export interface Config {
  assistantPolicy: PolicyConfig
  personalMemory: MemoryConfig
  personalWiki: WikiConfig
  assistantAutomations: AutomationsConfig
}

export const Config = Schema.object({
  assistantPolicy: AssistantPolicyService.Config.required(),
  personalMemory: PersonalMemoryService.Config.required(),
  personalWiki: PersonalWikiService.Config.required(),
  assistantAutomations: AssistantAutomationsService.Config.required(),
}) as Schema<Config>

export const name = 'dsh-ray-personal-assistant'
export { version }

const ACTIVE_FIBER_STATE = 2

function isActiveFiber(fiber: Fiber): boolean {
  return fiber.uid !== null && fiber.state === ACTIVE_FIBER_STATE
}

function sameConfigValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true
  if (left === null || right === null || typeof left !== 'object' || typeof right !== 'object') {
    return false
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false
    return left.every((item, index) => sameConfigValue(item, right[index]))
  }
  const leftObj = left as Record<string, unknown>
  const rightObj = right as Record<string, unknown>
  const leftKeys = Object.keys(leftObj).filter(key => leftObj[key] !== undefined)
  const rightKeys = Object.keys(rightObj).filter(key => rightObj[key] !== undefined)
  if (leftKeys.length !== rightKeys.length) return false
  for (const key of leftKeys) {
    if (!Object.hasOwn(rightObj, key) || !sameConfigValue(leftObj[key], rightObj[key])) return false
  }
  return true
}

export async function apply(ctx: Context, input: Config): Promise<void> {
  const config = Config(input)
  const policyFiber = ctx.plugin(AssistantPolicyService, config.assistantPolicy)
  await policyFiber
  installRayHostKernelIsolation(ctx, () => ctx.get('assistantPolicy')?.rayHomeDir?.())
  const memoryFiber = ctx.plugin(PersonalMemoryService, config.personalMemory)
  await memoryFiber
  const wikiFiber = ctx.plugin(PersonalWikiService, config.personalWiki)
  await wikiFiber
  const automationsFiber = ctx.plugin(AssistantAutomationsService, config.assistantAutomations)
  await automationsFiber

  let currentConfig = config
  let updateQueue: Promise<void> = Promise.resolve()

  ctx.on('internal/update', (nextConfig: Config, next) => {
    const run = async (): Promise<void> => {
      if (
        !isActiveFiber(ctx.fiber)
        || !isActiveFiber(policyFiber)
        || !isActiveFiber(memoryFiber)
        || !isActiveFiber(wikiFiber)
        || !isActiveFiber(automationsFiber)
        || requiresAssistantPolicyRestart(currentConfig.assistantPolicy, nextConfig.assistantPolicy)
      ) {
        return await next()
      }
      const prevConfig = currentConfig
      const applied: Array<() => Promise<void>> = []
      try {
        if (!sameConfigValue(prevConfig.assistantPolicy, nextConfig.assistantPolicy)) {
          await policyFiber.update(nextConfig.assistantPolicy, true)
          applied.push(async () => { await policyFiber.update(prevConfig.assistantPolicy, true) })
        }
        if (!sameConfigValue(prevConfig.personalMemory, nextConfig.personalMemory)) {
          await memoryFiber.update(nextConfig.personalMemory, true)
          applied.push(async () => { await memoryFiber.update(prevConfig.personalMemory, true) })
        }
        if (!sameConfigValue(prevConfig.personalWiki, nextConfig.personalWiki)) {
          await wikiFiber.update(nextConfig.personalWiki, true)
          applied.push(async () => { await wikiFiber.update(prevConfig.personalWiki, true) })
        }
        if (!sameConfigValue(prevConfig.assistantAutomations, nextConfig.assistantAutomations)) {
          await automationsFiber.update(nextConfig.assistantAutomations, true)
          applied.push(async () => { await automationsFiber.update(prevConfig.assistantAutomations, true) })
        }
        currentConfig = nextConfig
      } catch (error) {
        currentConfig = prevConfig
        for (const rollback of applied.reverse()) {
          await rollback().catch(() => {})
        }
        throw error
      }
    }
    const task = updateQueue.then(run)
    updateQueue = task.catch(() => {})
    return task
  })
}
