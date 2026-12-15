import { canonicalGrowthJson, growthSha256 } from './canonical.js'

/**
 * Shared O(1) Capability Catalog contracts and `registerCatalogAwareTool` helper.
 *
 * Capability Catalog is strictly a discovery and agent-scoped visibility index
 * layered over Host `ctx.tools.register(..., { when })`:
 * - NEVER a second tool registry (`ctx.tools` remains the sole registry).
 * - NEVER a permission source (`assistant-policy` + `tools/pre-execute` + `tools.guard`
 *   remain sole enforcement authorities).
 * - NEVER hides or shadows DSH native tools.
 */

export const RESIDENT_RAY_TOOL_NAMES = [
  'capability_catalog',
  'delivery_reply',
  'ticket_dispatch',
  'ticket_followup',
  'memory_search',
  'episode_recall',
  'wiki_search',
  'ray_owner_veto',
] as const

export type ResidentRayToolName = (typeof RESIDENT_RAY_TOOL_NAMES)[number]

export const RESIDENT_RAY_TOOL_NAME_SET: ReadonlySet<string> = new Set<string>(RESIDENT_RAY_TOOL_NAMES)

/** Worker-scoped resident tool (replaces owner-only resident tools in worker sessions). */
export const WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES: ReadonlySet<string> = new Set<string>(['ticket_handback'])

export const MCP_RESOURCE_TOOL_NAMES: ReadonlySet<string> = new Set<string>([
  'list_mcp_resources',
  'list_mcp_resource_templates',
  'read_mcp_resource',
])

export function isMcpResourceToolName(name: string): boolean {
  return MCP_RESOURCE_TOOL_NAMES.has(name)
}

export function isMcpToolName(name: string): boolean {
  return name.startsWith('mcp__') || MCP_RESOURCE_TOOL_NAMES.has(name)
}

export type CapabilityCatalogKind = 'ray-tool' | 'ray-skill' | 'ray-plugin-tool' | 'mcp-tool' | 'mcp-resource-tool'

export type CapabilityCatalogToolUpdateMode = 'addition-only' | 'in-history'

export interface CapabilityCatalogEntry {
  readonly id: string
  readonly kind: CapabilityCatalogKind
  readonly name: string
  readonly description: string
  readonly plugin: string
  readonly serverName?: string
  readonly resident?: boolean
  readonly summary?: string
  readonly tags?: readonly string[]
  readonly invocation?: string
  readonly gated?: boolean
  readonly origin?: 'factory' | 'self' | 'taught'
  readonly pluginSlug?: string
  readonly version?: string
  readonly parameterNames?: readonly string[]
  readonly schemaBytes?: number
}

export interface CapabilityCatalogRouteSupport {
  readonly configuredEnabled: boolean
  readonly catalogActiveForRoute: boolean
  readonly toolUpdate: CapabilityCatalogToolUpdateMode | undefined
  readonly provider?: string
  readonly model?: string
  readonly reason:
    | 'config-disabled'
    | 'unsupported-route-tool-update-undefined'
    | 'supported-addition-only'
    | 'supported-in-history'
    | 'route-unknown'
}

export interface CapabilityCatalogActivationContext {
  readonly agent?: unknown
  readonly modelSelection?: { readonly provider?: string; readonly model?: string }
  readonly signal?: AbortSignal
}

export interface CapabilityCatalogServicePort {
  isEnabled(): boolean
  registerEntry(entry: CapabilityCatalogEntry): () => void
  isToolVisible(
    activation: CapabilityCatalogActivationContext,
    toolName: string,
  ): boolean | Promise<boolean>
  isToolVisibleSync?(
    activation: CapabilityCatalogActivationContext,
    toolName: string,
  ): boolean
  resolveRouteSupport?(
    selection?: { readonly provider?: string; readonly model?: string },
    signal?: AbortSignal,
  ): Promise<CapabilityCatalogRouteSupport>
  getActivatedToolNames?(agent: unknown): readonly string[]
}

export interface CatalogToolMeta {
  readonly plugin: string
  readonly kind?: CapabilityCatalogKind
  readonly serverName?: string
  readonly resident?: boolean
  readonly summary?: string
  readonly tags?: readonly string[]
  readonly invocation?: string
  readonly gated?: boolean
  readonly origin?: 'factory' | 'self' | 'taught'
  readonly pluginSlug?: string
  readonly version?: string
}

export interface CatalogToolDefinitionLike {
  readonly name: string
  readonly description: string
  readonly parameters?: Readonly<Record<string, unknown>>
}

export interface CatalogToolRegistrationOptionsLike {
  readonly when?: (activation: CapabilityCatalogActivationContext) => boolean | Promise<boolean>
}

export interface CatalogToolRuntimeLike<TDef = CatalogToolDefinitionLike> {
  register(
    definition: TDef,
    options?: CatalogToolRegistrationOptionsLike,
  ): () => void
  include?(registry: {
    get(name: string, scope?: unknown): TDef | undefined
    getAll(scope?: unknown): readonly TDef[]
  }): () => void
}

export interface CatalogContextLike<TDef = CatalogToolDefinitionLike> {
  readonly root?: object
  readonly tools: CatalogToolRuntimeLike<TDef>
  readonly effect?: (callback: () => () => void, label?: string) => () => void
  get?(name: string, required?: boolean): unknown
}

const CORDIS_ROOT_SYM = Symbol.for('cordis.root')

function resolveRootKey(ctx: object): object {
  const symRoot = (ctx as Record<symbol, unknown>)[CORDIS_ROOT_SYM]
  if (symRoot !== null && typeof symRoot === 'object') return symRoot
  const propRoot = (ctx as { readonly root?: unknown }).root
  if (propRoot !== null && typeof propRoot === 'object') return propRoot
  return ctx
}

interface RootCatalogState {
  port: CapabilityCatalogServicePort | undefined
  active: boolean
  readonly entries: Map<string, CapabilityCatalogEntry>
  readonly listeners: Set<(active: boolean) => void>
}

const CAPABILITY_CATALOG_ROOTS_KEY = '__dshRayCapabilityCatalogRootsV1__'

function sharedCatalogRoots(): WeakMap<object, RootCatalogState> {
  const g = globalThis as Record<string, unknown>
  const existing = g[CAPABILITY_CATALOG_ROOTS_KEY]
  if (existing instanceof WeakMap) {
    return existing as WeakMap<object, RootCatalogState>
  }
  const created = new WeakMap<object, RootCatalogState>()
  Object.defineProperty(g, CAPABILITY_CATALOG_ROOTS_KEY, {
    configurable: false,
    enumerable: false,
    writable: false,
    value: created,
  })
  return created
}

function getOrCreateRootState(rootKey: object): RootCatalogState {
  const roots = sharedCatalogRoots()
  let state = roots.get(rootKey)
  if (state === undefined) {
    state = {
      port: undefined,
      active: false,
      entries: new Map<string, CapabilityCatalogEntry>(),
      listeners: new Set<(active: boolean) => void>(),
    }
    roots.set(rootKey, state)
  }
  return state
}

function resolveToolsFromContext<TDef>(value: unknown): CatalogToolRuntimeLike<TDef> | undefined {
  if (value === null || typeof value !== 'object') return undefined
  const rec = value as {
    get?: (name: string, required?: boolean) => unknown
    tools?: unknown
  }
  if (typeof rec.get === 'function') {
    try {
      const fromGet = rec.get('tools', false)
      if (
        fromGet !== null
        && typeof fromGet === 'object'
        && typeof (fromGet as { register?: unknown }).register === 'function'
      ) {
        return fromGet as CatalogToolRuntimeLike<TDef>
      }
    } catch {
      // Ignore strict inject lookup errors; fall through cleanly.
    }
  }
  try {
    if (
      rec.tools !== null
      && typeof rec.tools === 'object'
      && typeof (rec.tools as { register?: unknown }).register === 'function'
    ) {
      return rec.tools as CatalogToolRuntimeLike<TDef>
    }
  } catch {
    // Cordis strict mode throws on ctx.tools without inject; rely on ctx.get('tools', false) above.
  }
  return undefined
}

export function getCapabilityCatalogEntriesForRoot(ctx: object): readonly CapabilityCatalogEntry[] {
  const rootKey = resolveRootKey(ctx)
  const state = sharedCatalogRoots().get(rootKey)
  return state === undefined ? [] : [...state.entries.values()]
}

export function resolveCapabilityCatalogPort(ctx: object & { get?: (name: string, required?: boolean) => unknown }): CapabilityCatalogServicePort | undefined {
  const rootKey = resolveRootKey(ctx)
  const fromState = sharedCatalogRoots().get(rootKey)?.port
  if (fromState !== undefined) return fromState
  if (typeof ctx.get === 'function') {
    try {
      const policy = ctx.get('assistantPolicy', false) as { capabilityCatalog?: CapabilityCatalogServicePort } | undefined
      if (policy?.capabilityCatalog !== undefined) return policy.capabilityCatalog
    } catch {
      // Ignore if assistantPolicy is unavailable.
    }
  }
  return undefined
}

export function attachCapabilityCatalogPort(
  ctx: object,
  port: CapabilityCatalogServicePort,
): () => void {
  const rootKey = resolveRootKey(ctx)
  const state = getOrCreateRootState(rootKey)
  state.port = port
  const entryDisposers: Array<() => void> = []
  for (const entry of state.entries.values()) {
    entryDisposers.push(port.registerEntry(entry))
  }
  const nextActive = port.isEnabled()
  state.active = nextActive
  for (const listener of Array.from(state.listeners)) {
    try {
      listener(nextActive)
    } catch {
      // Isolate listener errors during catalog attach.
    }
  }
  return () => {
    for (const dispose of entryDisposers.splice(0).reverse()) {
      try {
        dispose()
      } catch {
        // Ignore cleanup errors.
      }
    }
    if (state.port === port) {
      state.port = undefined
      state.active = false
      for (const listener of Array.from(state.listeners)) {
        try {
          listener(false)
        } catch {
          // Ignore cleanup errors during detach.
        }
      }
    }
  }
}

export function notifyCapabilityCatalogEnabledChanged(
  ctx: object,
  enabled: boolean,
): void {
  const rootKey = resolveRootKey(ctx)
  const state = getOrCreateRootState(rootKey)
  if (state.active === enabled) return
  state.active = enabled
  for (const listener of Array.from(state.listeners)) {
    try {
      listener(enabled)
    } catch {
      // Isolate listener errors during live toggle.
    }
  }
}

function computeToolSchemaBytes(def: CatalogToolDefinitionLike): number {
  const payload = {
    name: def.name,
    description: def.description,
    parameters: def.parameters ?? {},
  }
  return Buffer.byteLength(JSON.stringify(payload), 'utf8')
}

export function registerCatalogAwareTool<TDef extends CatalogToolDefinitionLike>(
  ctxOrTools: CatalogContextLike<TDef> | CatalogToolRuntimeLike<TDef>,
  meta: CatalogToolMeta,
  def: TDef,
  options?: CatalogToolRegistrationOptionsLike,
): () => void {
  const ctxTools = resolveToolsFromContext<TDef>(ctxOrTools)
  const originalWhen = options?.when

  if (ctxTools === undefined) {
    const directTools = ctxOrTools as CatalogToolRuntimeLike<TDef>
    if (typeof directTools?.register !== 'function') {
      throw new Error('registerCatalogAwareTool: expected a Cordis Context or ToolRuntime with register()')
    }
    if (originalWhen !== undefined && typeof directTools.include === 'function') {
      const visibleFor = (scope: unknown): boolean => {
        if (scope === undefined) return true
        const allowed = originalWhen({ agent: scope })
        return allowed !== false
      }
      return directTools.include({
        get: (name, scope) => (name === def.name && visibleFor(scope) ? def : undefined),
        getAll: scope => (visibleFor(scope) ? [def] : []),
      })
    }
    return directTools.register(def, options)
  }

  const tools = ctxTools
  const catalogCtx = ctxOrTools as CatalogContextLike<TDef>
  const rootKey = resolveRootKey(catalogCtx)
  const state = getOrCreateRootState(rootKey)
  const isResident = meta.resident === true
    || RESIDENT_RAY_TOOL_NAME_SET.has(def.name)
    || WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES.has(def.name)

  const entryId = meta.kind === 'ray-plugin-tool' && meta.pluginSlug
    ? `plugin:${meta.pluginSlug}:${def.name}`
    : `tool:${def.name}`

  const entry: CapabilityCatalogEntry = {
    id: entryId,
    kind: meta.kind ?? 'ray-tool',
    name: def.name,
    description: def.description,
    plugin: meta.plugin,
    ...(meta.serverName === undefined ? {} : { serverName: meta.serverName }),
    resident: isResident,
    ...(meta.summary === undefined ? {} : { summary: meta.summary }),
    ...(meta.tags === undefined ? {} : { tags: meta.tags }),
    ...(meta.invocation === undefined ? {} : { invocation: meta.invocation }),
    ...(meta.gated === undefined ? {} : { gated: meta.gated }),
    ...(meta.origin === undefined ? {} : { origin: meta.origin }),
    ...(meta.pluginSlug === undefined ? {} : { pluginSlug: meta.pluginSlug }),
    ...(meta.version === undefined ? {} : { version: meta.version }),
    parameterNames: Object.keys(def.parameters ?? {}),
    schemaBytes: computeToolSchemaBytes(def),
  }

  state.entries.set(entry.id, entry)
  let portEntryDispose = state.port?.registerEntry(entry)

  let currentToolDispose: (() => void) | undefined
  let currentUsesCatalogWhen: boolean | undefined
  let disposed = false

  const applyRegistration = (catalogActive: boolean): void => {
    if (disposed) return
    const shouldUseCatalogWhen = catalogActive && !isResident
    if (currentToolDispose !== undefined && currentUsesCatalogWhen === shouldUseCatalogWhen) {
      return
    }
    if (currentToolDispose !== undefined) {
      try {
        currentToolDispose()
      } catch {
        // Ignore if tool layer already disposed.
      }
      currentToolDispose = undefined
    }
    currentUsesCatalogWhen = shouldUseCatalogWhen
    if (!shouldUseCatalogWhen && originalWhen === undefined) {
      currentToolDispose = tools.register(def)
      return
    }
    if (typeof tools.include === 'function') {
      const visibleFor = (scope: unknown): boolean => {
        if (scope === undefined) return true
        if (originalWhen !== undefined) {
          const allowed = originalWhen({ agent: scope })
          if (allowed === false) return false
        }
        if (!shouldUseCatalogWhen) return true
        const port = state.port ?? resolveCapabilityCatalogPort(catalogCtx)
        if (port === undefined) return true
        if (typeof port.isToolVisibleSync === 'function') {
          return port.isToolVisibleSync({ agent: scope }, def.name)
        }
        const syncResult = port.isToolVisible({ agent: scope }, def.name)
        return syncResult !== false
      }
      currentToolDispose = tools.include({
        get: (name, scope) => (name === def.name && visibleFor(scope) ? def : undefined),
        getAll: scope => (visibleFor(scope) ? [def] : []),
      })
      return
    }
    if (!shouldUseCatalogWhen) {
      currentToolDispose = tools.register(
        def,
        originalWhen === undefined ? undefined : { when: originalWhen },
      )
      return
    }
    const mergedWhen = async (activation: CapabilityCatalogActivationContext): Promise<boolean> => {
      if (originalWhen !== undefined && !(await originalWhen(activation))) {
        return false
      }
      const port = state.port ?? resolveCapabilityCatalogPort(catalogCtx)
      if (port === undefined) return true
      return await port.isToolVisible(activation, def.name)
    }
    currentToolDispose = tools.register(def, { when: mergedWhen })
  }

  applyRegistration(state.active)

  const listener = (active: boolean): void => {
    if (disposed) return
    if (active && portEntryDispose === undefined && state.port !== undefined) {
      portEntryDispose = state.port.registerEntry(entry)
    }
    applyRegistration(active)
  }
  state.listeners.add(listener)

  const cleanup = (): void => {
    if (disposed) return
    disposed = true
    state.listeners.delete(listener)
    if (state.entries.get(entry.id) === entry) {
      state.entries.delete(entry.id)
    }
    if (portEntryDispose !== undefined) {
      try {
        portEntryDispose()
      } catch {
        // Ignore cleanup errors.
      }
      portEntryDispose = undefined
    }
    if (currentToolDispose !== undefined) {
      try {
        currentToolDispose()
      } catch {
        // Ignore cleanup errors.
      }
      currentToolDispose = undefined
    }
  }

  if (typeof catalogCtx.effect === 'function') {
    try {
      return catalogCtx.effect(() => cleanup, `capability-catalog.tool(${def.name})`)
    } catch {
      // Fallback to direct cleanup handle when ctx.effect is unavailable.
    }
  }
  return cleanup
}

export function formatCapabilityAbApprovalTarget(execution: {
  readonly arguments?: unknown
  readonly agent?: {
    readonly model?: { readonly current?: () => { readonly provider?: unknown; readonly model?: unknown } | undefined }
    readonly options?: { readonly provider?: unknown; readonly model?: unknown }
  }
}): string {
  const args = execution.arguments !== null && typeof execution.arguments === 'object' && !Array.isArray(execution.arguments)
    ? execution.arguments as Record<string, unknown>
    : undefined
  let currentModel: { readonly provider?: unknown; readonly model?: unknown } | undefined
  try {
    currentModel = execution.agent?.model?.current?.()
  } catch {
    currentModel = undefined
  }
  const provider = typeof args?.['provider'] === 'string' && args['provider'].trim() !== ''
    ? args['provider'].trim()
    : typeof currentModel?.provider === 'string' && currentModel.provider.trim() !== ''
      ? currentModel.provider.trim()
      : typeof execution.agent?.options?.provider === 'string' && execution.agent.options.provider.trim() !== ''
        ? execution.agent.options.provider.trim()
        : 'unresolved'
  const model = typeof args?.['model'] === 'string' && args['model'].trim() !== ''
    ? args['model'].trim()
    : typeof currentModel?.model === 'string' && currentModel.model.trim() !== ''
      ? currentModel.model.trim()
      : typeof execution.agent?.options?.model === 'string' && execution.agent.options.model.trim() !== ''
        ? execution.agent.options.model.trim()
        : 'unresolved'
  const budgetId = typeof args?.['policy_budget_id'] === 'string' && args['policy_budget_id'].trim() !== ''
    ? args['policy_budget_id'].trim()
    : 'none'
  const repeats = typeof args?.['repeats'] === 'number' && Number.isFinite(args['repeats'])
    ? Math.trunc(args['repeats'])
    : 2
  const dryRun = args?.['dry_run'] === true ? 'dry' : 'live'
  const applyOnPass = args?.['apply_on_pass'] === false ? 'no-apply' : 'apply'
  const lane = args?.['energy_lane'] === 'free' ? 'free' : 'owner'
  let serialized = 'null'
  try {
    serialized = canonicalGrowthJson(execution.arguments ?? null)
  } catch {
    try {
      serialized = JSON.stringify(execution.arguments ?? null) ?? 'null'
    } catch {
      serialized = 'unserializable'
    }
  }
  const paramsDigest = growthSha256(serialized).slice(0, 16)
  return `capability_ab:${provider}/${model}:${dryRun}:${applyOnPass}:budget=${budgetId}:repeats=${repeats}:lane=${lane}:${paramsDigest}`.slice(0, 512)
}
