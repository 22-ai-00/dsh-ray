import Schema from '@deepseek-ai/schemastery'
import type { Context } from '@deepseek-ai/cordis'
import { version } from './version.js'
import { OwnerConsoleService } from './service.js'
import { TYPERT } from './typert.js'

export const name = 'dsh-ray-owner-console'
export { version }
export {
  handleOwnerConsoleControlAction,
  type OwnerConsoleControlDeps,
  type OwnerConsoleControlRequest,
  type OwnerConsoleControlResult,
} from './autonomy-control.js'
export {
  OWNER_UPDATE_SLASH_USAGE,
  formatOwnerConsoleVersionSummary,
  parseOwnerSelfIterationCommand,
  parseOwnerUpdateSlashUsageError,
  parseOwnerVersionQuery,
  parseOwnerVetoCommand,
  type OwnerSelfIterationAction,
  type OwnerVersionQueryIntent,
  type ParsedOwnerSelfIterationCommand,
  type ParsedOwnerVersionQuery,
  type ParsedOwnerVetoCommand,
} from './nl-control.js'
export {
  collectOwnerConsoleVersionInfo,
  type CollectOwnerConsoleVersionOptions,
} from './version-info.js'
export type {
  AssistantVersionPluginEntry,
  AssistantVersionReport,
  OwnerConsoleVersionReport,
} from './typert.js'

/** The console only reads Host state in this slice; no peer service is required. */
export const inject = ['typert']

export interface OwnerConsoleConfig {
  /** Optional default Feishu app id used only as a fallback when the panel cannot
   * discover one from the Host environment; the panel always configures the
   * lark-channel connector entry, never a lark-cli binary. */
  readonly feishuAppId: string
  /** Persist whether Desktop chat renders detailed COT / tool execution process logs (default false, volatile). */
  readonly showProcessLogs?: boolean
}

function unwrapVolatile(value: unknown): unknown {
  const getter = value !== null && typeof value === 'object' ? (value as { get?: unknown }).get : undefined
  return typeof getter === 'function' ? (value as { get(): unknown }).get() : value
}

function unwrapOwnerConsoleConfig(config: OwnerConsoleConfig): OwnerConsoleConfig {
  const record = config as unknown as Record<string, unknown>
  return Object.fromEntries(Object.entries(record).map(([key, value]) => [key, unwrapVolatile(value)])) as unknown as OwnerConsoleConfig
}

const schema = Schema.object({
  feishuAppId: Schema.string().default('')
    .description('可选的默认飞书 appId；仅作为一键探测的回退值。appSecret 不进入配置。'),
  showProcessLogs: Schema.boolean().default(false).volatile()
    .description('是否在桌面端对话流中展示可展开的思考与工具执行过程日志（默认隐藏）。'),
})

export const Config = new Proxy(schema, {
  apply(target, thisArg, argumentsList: [unknown?]) {
    const raw = argumentsList[0]
    const input = raw !== null && typeof raw === 'object' && !Array.isArray(raw)
      ? Object.fromEntries(Object.entries(raw).map(([key, value]) => [key, unwrapVolatile(value)]))
      : raw
    return unwrapOwnerConsoleConfig(Reflect.apply(target, thisArg, [input]) as OwnerConsoleConfig)
  },
}) as unknown as Schema<OwnerConsoleConfig>

export function hasOnlyVolatileOwnerConsoleChanges(
  previous: Readonly<OwnerConsoleConfig>,
  next: Readonly<OwnerConsoleConfig>,
): boolean {
  return previous.feishuAppId === next.feishuAppId
}

export function apply(ctx: Context, input: OwnerConsoleConfig): void {
  let liveInput: OwnerConsoleConfig = input
  let currentConfig = Config(input)
  const service = new OwnerConsoleService(ctx, currentConfig)
  ctx.typert.register(TYPERT)
  if (typeof ctx.on === 'function') {
    ctx.on('loader/volatile-update' as never, () => {
      try {
        currentConfig = Config(liveInput)
        service.updateConfig(currentConfig)
      } catch (error) {
        ctx.logger.warn(`${name}: volatile update skipped (${error instanceof Error ? error.message : String(error)})`)
      }
    })
    ctx.on('internal/update', (nextConfig, next) => {
      let normalizedNext: OwnerConsoleConfig
      try {
        normalizedNext = Config(nextConfig)
      } catch {
        return next()
      }
      if (!hasOnlyVolatileOwnerConsoleChanges(currentConfig, normalizedNext)) {
        return next()
      }
      liveInput = nextConfig
      currentConfig = normalizedNext
      service.updateConfig(normalizedNext)
      return undefined
    })
  }
}
