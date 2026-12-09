import {
  listLarkSlashCommandSpecs,
  SAFE_NATIVE_COMMANDS,
  type LarkSlashCommandDescriptor,
} from '@dsh-ray/assistant-delivery'
import {
  LarkTransportError,
  type LarkSlashCommandItem,
  type LarkSlashCommandSpec,
  type LarkTransport,
} from './types.js'

export const FEISHU_SLASH_COMMAND_LIMIT = 100

/** Legacy PersonalAgent & retired session-reset commands absent from assistant-delivery. */
export const DEAD_PRESET_SLASH_COMMANDS: ReadonlySet<string> = new Set([
  'new',
  'clear',
  'sessions',
  'cd',
  'ws',
  'get',
  'goal',
  'plan',
])

export const DEFAULT_PRESERVED_SLASH_COMMANDS: ReadonlySet<string> = new Set(SAFE_NATIVE_COMMANDS)

export interface LarkSlashCommandReconcileOptions {
  readonly desired?: readonly LarkSlashCommandSpec[]
  readonly pruneUnknown?: boolean
  readonly deleteCommands?: ReadonlySet<string>
  readonly preserveCommands?: ReadonlySet<string>
  readonly signal?: AbortSignal
}

export type LarkSlashCommandReconcileStatus =
  | 'reconciled'
  | 'skipped-unsupported'
  | 'skipped-permission-denied'
  | 'failed'

export interface LarkSlashCommandReconcileResult {
  readonly status: LarkSlashCommandReconcileStatus
  readonly created: readonly string[]
  readonly updated: readonly string[]
  readonly deleted: readonly string[]
  readonly unchanged: readonly string[]
  readonly preserved: readonly string[]
  readonly skippedDueToCap: readonly string[]
  readonly errorCode?: string
  readonly errorMessage?: string
}

export function toLarkSlashCommandSpecs(
  descriptors: readonly LarkSlashCommandDescriptor[],
): readonly LarkSlashCommandSpec[] {
  return descriptors.map(entry => ({
    command: entry.name,
    description: entry.description,
  }))
}

export function getCanonicalLarkSlashCommandSpecs(options?: Readonly<{
  activeNativeCommandNames?: Iterable<string>
}>): readonly LarkSlashCommandSpec[] {
  return toLarkSlashCommandSpecs(listLarkSlashCommandSpecs(options))
}

function sameOptionalRecord(
  actual: Readonly<Record<string, string>> | undefined,
  expected: Readonly<Record<string, string>> | undefined,
): boolean {
  if (expected === undefined) return true
  if (actual === undefined) return Object.keys(expected).length === 0
  const actualKeys = Object.keys(actual)
  const expectedKeys = Object.keys(expected)
  if (actualKeys.length !== expectedKeys.length) return false
  return expectedKeys.every(key => actual[key] === expected[key])
}

function slashCommandNeedsUpdate(
  live: LarkSlashCommandItem,
  desired: LarkSlashCommandSpec,
): boolean {
  if (live.description.defaultValue !== desired.description) return true
  if (!sameOptionalRecord(live.description.i18n, desired.i18n)) return true
  if (desired.iconKey !== undefined && live.iconKey !== desired.iconKey) return true
  return false
}

function buildResult(
  status: LarkSlashCommandReconcileStatus,
  data: {
    created?: readonly string[]
    updated?: readonly string[]
    deleted?: readonly string[]
    unchanged?: readonly string[]
    preserved?: readonly string[]
    skippedDueToCap?: readonly string[]
    errorCode?: string
    errorMessage?: string
  } = {},
): LarkSlashCommandReconcileResult {
  return {
    status,
    created: data.created ?? [],
    updated: data.updated ?? [],
    deleted: data.deleted ?? [],
    unchanged: data.unchanged ?? [],
    preserved: data.preserved ?? [],
    skippedDueToCap: data.skippedDueToCap ?? [],
    ...(data.errorCode === undefined ? {} : { errorCode: data.errorCode }),
    ...(data.errorMessage === undefined ? {} : { errorMessage: data.errorMessage }),
  }
}

function failureResult(
  error: unknown,
  partial: {
    created?: readonly string[]
    updated?: readonly string[]
    deleted?: readonly string[]
    unchanged?: readonly string[]
    preserved?: readonly string[]
    skippedDueToCap?: readonly string[]
  } = {},
): LarkSlashCommandReconcileResult {
  if (error instanceof LarkTransportError && error.code === 'permission_denied') {
    return buildResult('skipped-permission-denied', {
      ...partial,
      errorCode: error.code,
      errorMessage: error.message,
    })
  }
  return buildResult('failed', {
    ...partial,
    errorCode: error instanceof LarkTransportError ? error.code : 'unknown',
    errorMessage: error instanceof Error ? error.message : String(error),
  })
}

export async function reconcileLarkSlashCommands(
  transport: Pick<
    LarkTransport,
    'listSlashCommands' | 'createSlashCommand' | 'updateSlashCommand' | 'deleteSlashCommand'
  >,
  options: LarkSlashCommandReconcileOptions = {},
): Promise<LarkSlashCommandReconcileResult> {
  if (typeof transport.listSlashCommands !== 'function') {
    return buildResult('skipped-unsupported')
  }
  const { signal } = options
  if (signal?.aborted) {
    return buildResult('failed', {
      errorCode: 'not_connected',
      errorMessage: 'Lark slash command reconciliation was aborted',
    })
  }

  const pruneUnknown = options.pruneUnknown ?? true
  const deleteCommands = options.deleteCommands ?? DEAD_PRESET_SLASH_COMMANDS
  const preserveCommands = options.preserveCommands ?? DEFAULT_PRESERVED_SLASH_COMMANDS
  const rawDesired = options.desired ?? getCanonicalLarkSlashCommandSpecs()
  const desiredByName = new Map<string, LarkSlashCommandSpec>()
  for (const spec of rawDesired) {
    const command = spec.command.trim()
    if (command === '' || deleteCommands.has(command) || desiredByName.has(command)) continue
    desiredByName.set(command, {
      ...spec,
      command,
      description: spec.description.trim(),
    })
    if (desiredByName.size >= FEISHU_SLASH_COMMAND_LIMIT) break
  }

  let liveItems: readonly LarkSlashCommandItem[]
  try {
    liveItems = await transport.listSlashCommands(signal)
  } catch (error) {
    return failureResult(error)
  }

  const primaryLiveByName = new Map<string, LarkSlashCommandItem>()
  const toDelete: LarkSlashCommandItem[] = []
  const preserved: string[] = []

  for (const item of liveItems) {
    const shouldDeleteExplicitly = deleteCommands.has(item.command)
    const isDesired = desiredByName.has(item.command)
    const isPreserved = preserveCommands.has(item.command)
    if (shouldDeleteExplicitly) {
      toDelete.push(item)
      continue
    }
    if (primaryLiveByName.has(item.command)) {
      toDelete.push(item)
      continue
    }
    if (!isDesired && pruneUnknown && !isPreserved) {
      toDelete.push(item)
      continue
    }
    primaryLiveByName.set(item.command, item)
    if (!isDesired) {
      preserved.push(item.command)
    }
  }

  const toUpdate: Array<{ item: LarkSlashCommandItem; spec: LarkSlashCommandSpec }> = []
  const toCreate: LarkSlashCommandSpec[] = []
  const unchanged: string[] = []

  for (const spec of desiredByName.values()) {
    const live = primaryLiveByName.get(spec.command)
    if (live === undefined) {
      toCreate.push(spec)
    } else if (slashCommandNeedsUpdate(live, spec)) {
      toUpdate.push({ item: live, spec })
    } else {
      unchanged.push(spec.command)
    }
  }

  const created: string[] = []
  const updated: string[] = []
  const deleted: string[] = []
  const skippedDueToCap: string[] = []
  let activeCount = liveItems.length

  try {
    if (typeof transport.deleteSlashCommand === 'function') {
      for (const item of toDelete) {
        if (signal?.aborted) {
          return buildResult('failed', {
            created,
            updated,
            deleted,
            unchanged,
            preserved,
            skippedDueToCap,
            errorCode: 'not_connected',
            errorMessage: 'Lark slash command reconciliation was aborted',
          })
        }
        await transport.deleteSlashCommand(item.commandId, signal)
        deleted.push(item.command)
        activeCount = Math.max(0, activeCount - 1)
      }
    }

    if (typeof transport.updateSlashCommand === 'function') {
      for (const { item, spec } of toUpdate) {
        if (signal?.aborted) {
          return buildResult('failed', {
            created,
            updated,
            deleted,
            unchanged,
            preserved,
            skippedDueToCap,
            errorCode: 'not_connected',
            errorMessage: 'Lark slash command reconciliation was aborted',
          })
        }
        await transport.updateSlashCommand(item.commandId, {
          description: spec.description,
          ...(spec.i18n === undefined ? {} : { i18n: spec.i18n }),
          ...(spec.iconKey === undefined ? {} : { iconKey: spec.iconKey }),
        }, signal)
        updated.push(spec.command)
      }
    }

    if (typeof transport.createSlashCommand === 'function') {
      for (const spec of toCreate) {
        if (signal?.aborted) {
          return buildResult('failed', {
            created,
            updated,
            deleted,
            unchanged,
            preserved,
            skippedDueToCap,
            errorCode: 'not_connected',
            errorMessage: 'Lark slash command reconciliation was aborted',
          })
        }
        if (activeCount >= FEISHU_SLASH_COMMAND_LIMIT) {
          skippedDueToCap.push(spec.command)
          continue
        }
        await transport.createSlashCommand(spec, signal)
        created.push(spec.command)
        activeCount += 1
      }
    }
  } catch (error) {
    return failureResult(error, {
      created,
      updated,
      deleted,
      unchanged,
      preserved,
      skippedDueToCap,
    })
  }

  return buildResult('reconciled', {
    created,
    updated,
    deleted,
    unchanged,
    preserved,
    skippedDueToCap,
  })
}
