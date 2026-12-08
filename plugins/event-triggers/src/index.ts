import type { Context } from '@deepseek-ai/cordis'
import { EventTriggersService, Config } from './service.js'
import type { EventTriggerConfig } from './config.js'
import { version } from './version.js'

export const name = 'dsh-ray-event-triggers'
export { Config, EventTriggersService, version }
export * from './config.js'
export * from './service.js'
export * from './source.js'
export * from './observer.js'
export * from './intake.js'
export * from './lark-calendar-sensor.js'
export * from './task-system-sensor.js'
export * from './calendar-sensor.js'
export * from './email-sensor.js'

export function apply(ctx: Context, config: import('./config.js').Config): void {
  const rawTriggers = Array.isArray(config?.triggers) ? config.triggers : []
  const triggers = rawTriggers.filter((trigger): trigger is EventTriggerConfig =>
    trigger !== null && typeof trigger === 'object',
  )
  const dependencies: string[] = []
  const needsCredentials = triggers.some(trigger =>
    trigger.kind === 'webhook'
    || ((trigger.kind === 'github-repository' || trigger.kind === 'task-system' || trigger.kind === 'calendar' || trigger.kind === 'email')
      && typeof trigger.credentialHandle === 'string' && trigger.credentialHandle !== ''),
  )
  if (needsCredentials) dependencies.push('credentialsKeychain')
  if (triggers.some(trigger => trigger.kind === 'github-repository' && trigger.externalGrant !== undefined)) dependencies.push('assistantActions')
  if (triggers.some(trigger => trigger.kind === 'lark-calendar')) dependencies.push('larkChannel')
  if (triggers.some(trigger => trigger.observer !== undefined)) dependencies.push('assistantDelivery')
  if (dependencies.length) {
    ctx.inject(dependencies as never, (credentialsCtx) => {
      new EventTriggersService(credentialsCtx, config)
    })
    return
  }
  new EventTriggersService(ctx, config)
}

// DSH unwraps default exports. Keep the consumer identity and conditional
// credential/owner-route injection on the object actually mounted by it.
export default { name, Config, apply }
