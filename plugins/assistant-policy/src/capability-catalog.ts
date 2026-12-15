import { existsSync, mkdirSync, readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import { defineTool, type ToolDefinition, type ToolExecution } from '@deepseek-ai/dsh-tools'
import {
  RESIDENT_RAY_TOOL_NAMES,
  RESIDENT_RAY_TOOL_NAME_SET,
  WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES,
  attachCapabilityCatalogPort,
  isMcpResourceToolName,
  isMcpToolName,
  notifyCapabilityCatalogEnabledChanged,
  type CapabilityCatalogActivationContext,
  type CapabilityCatalogEntry,
  type CapabilityCatalogKind,
  type CapabilityCatalogRouteSupport,
  type CapabilityCatalogServicePort,
  type CapabilityCatalogToolUpdateMode,
} from '@dsh-ray/assistant-growth-contract'
import { resolveMcpServerName } from './mcp-policy.js'
import type { RayHomeRuntime } from './ray-home-runtime.js'

const CAPABILITY_CATALOG_STATE_FILENAME = 'capability-catalog.json'
const CAPABILITY_EVOLUTION_ID = 'evolution:capabilityCatalog'

export interface PersistedCapabilityCatalogState {
  readonly enabled: boolean
  readonly updatedAt: number
  readonly source: 'owner-profile' | 'ab-eval' | 'veto'
  readonly planDigest?: string
  readonly supplier?: string
  readonly autobiographyEntryId?: string
}

export interface CapabilityCatalogServiceHost {
  readonly context: Context
  readonly isActive: () => boolean
  readonly registerPreauthorizedTool: (
    caller: Context,
    definition: ToolDefinition,
    authorize: (execution: ToolExecution) => boolean,
    options?: { denialReason: string },
  ) => () => void
  readonly isSessionTainted?: (agent: unknown) => boolean
  readonly isMcpServerBlockedInTaintedTurn?: (serverName: string) => boolean
  readonly resolveMcpServerName?: (publicName: string, extraServerNames?: Iterable<string>) => string | undefined
  readonly isMcpToolGated?: (serverName: string | undefined, publicName: string) => boolean
}

const CORDIS_ORIGINAL_SYM = Symbol.for('cordis.original')
const CORDIS_ROOT_SYM = Symbol.for('cordis.root')

interface WrappedToolsBinding {
  readonly rootTools: Record<string, unknown>
  readonly hadOwnRegister: boolean
  readonly origRegister: ((definition: ToolDefinition) => () => void)
  readonly hadOwnVisible: boolean
  readonly origVisible: ((scope?: unknown) => Map<string, unknown>) | undefined
  readonly hadOwnRegistered: boolean
  readonly origRegistered: ((name: string, scope?: unknown) => ToolDefinition | undefined) | undefined
  readonly wrappedRegister: ((definition: ToolDefinition) => () => void)
  readonly wrappedVisible: ((scope?: unknown) => Map<string, unknown>) | undefined
  readonly wrappedRegistered: ((name: string, scope?: unknown) => ToolDefinition | undefined) | undefined
  activeCatalog: CapabilityCatalogService | undefined
}

const WRAPPED_TOOLS_MAP = new WeakMap<object, WrappedToolsBinding>()

function resolveRootToolsTarget(tools: unknown): Record<string, unknown> | undefined {
  if (tools === null || typeof tools !== 'object') return undefined
  const orig = (tools as Record<symbol, unknown>)[CORDIS_ORIGINAL_SYM]
  if (orig !== null && typeof orig === 'object') {
    return orig as Record<string, unknown>
  }
  const proto = Object.getPrototypeOf(tools)
  if (
    proto !== null
    && proto !== Object.prototype
    && typeof (proto as { register?: unknown }).register === 'function'
  ) {
    return proto as Record<string, unknown>
  }
  return tools as Record<string, unknown>
}

function computeMcpToolSchemaBytes(def: ToolDefinition): number {
  return Buffer.byteLength(JSON.stringify({
    name: def.name,
    description: def.description,
    parameters: def.parameters ?? {},
  }), 'utf8')
}

function readPersistedState(path: string): PersistedCapabilityCatalogState | undefined {
  if (!existsSync(path)) return undefined
  try {
    const raw = JSON.parse(readFileSync(path, 'utf8')) as Partial<PersistedCapabilityCatalogState>
    if (typeof raw?.enabled !== 'boolean') return undefined
    return {
      enabled: raw.enabled,
      updatedAt: typeof raw.updatedAt === 'number' ? raw.updatedAt : Date.now(),
      source: raw.source === 'ab-eval' || raw.source === 'veto' ? raw.source : 'owner-profile',
      ...(typeof raw.planDigest === 'string' ? { planDigest: raw.planDigest } : {}),
      ...(typeof raw.supplier === 'string' ? { supplier: raw.supplier } : {}),
      ...(typeof raw.autobiographyEntryId === 'string' ? { autobiographyEntryId: raw.autobiographyEntryId } : {}),
    }
  } catch {
    return undefined
  }
}

export function extractSelectionFromAgent(
  agent: unknown,
): { readonly provider?: string; readonly model?: string } | undefined {
  if (agent === null || typeof agent !== 'object') return undefined
  const rec = agent as {
    model?: { current?: () => { provider?: string; model?: string } | undefined }
    options?: { provider?: string; model?: string }
  }
  try {
    const current = rec.model?.current?.()
    if (current?.provider && current?.model) {
      return { provider: current.provider, model: current.model }
    }
  } catch {
    // Ignore mock agent model getter failures.
  }
  if (rec.options?.provider && rec.options?.model) {
    return { provider: rec.options.provider, model: rec.options.model }
  }
  return undefined
}

function activationScopeKey(agent: unknown): object | undefined {
  if (agent === null || typeof agent !== 'object') return undefined
  const rec = agent as { session?: unknown }
  if (rec.session !== null && typeof rec.session === 'object') {
    return rec.session
  }
  return agent
}

export class CapabilityCatalogService implements CapabilityCatalogServicePort {
  private readonly entriesById = new Map<string, CapabilityCatalogEntry>()
  private readonly globalMcpEntryIds = new Set<string>()
  private readonly mcpServerInstructions = new Map<string, string>()
  private readonly routeSupportCache = new Map<string, CapabilityCatalogRouteSupport>()
  private mcpResourceServersNote: string | undefined
  private readonly disposers: Array<() => void> = []
  private readonly agentActivations = new WeakMap<object, { epoch: number; names: Set<string> }>()
  private activationEpoch = 0
  private configEnabled: boolean
  private profileState: PersistedCapabilityCatalogState | undefined
  private vetoedOverride = false
  private closed = false
  private syncToolRegistration: (() => void) | undefined

  constructor(
    private readonly host: CapabilityCatalogServiceHost,
    private readonly raySelf: RayHomeRuntime | undefined,
    options: { readonly configEnabled: boolean; readonly now?: () => number },
  ) {
    this.configEnabled = options.configEnabled === true
    if (this.raySelf !== undefined) {
      this.profileState = readPersistedState(this.statePath())
      if (this.profileState === undefined) {
        const cap = this.raySelf.snapshot(0).manifest.capabilities[CAPABILITY_EVOLUTION_ID]
        if (cap?.active === true) {
          this.profileState = {
            enabled: true,
            updatedAt: options.now?.() ?? Date.now(),
            source: 'owner-profile',
          }
        }
      }
    }

    const detachPort = attachCapabilityCatalogPort(this.host.context, this)
    this.disposers.push(detachPort)

    if (this.raySelf !== undefined) {
      const unsubVeto = this.raySelf.registerVetoHandler((req) => {
        const ref = req.targetCapabilityId ?? req.targetRef
        if (ref !== CAPABILITY_EVOLUTION_ID && req.targetRef !== CAPABILITY_EVOLUTION_ID) {
          return false
        }
        this.revertInOwnerProfile(req.reason ?? 'owner veto')
        return true
      })
      this.disposers.push(unsubVeto)
    }

    this.installRouteCacheHooks()
    this.installPromptOffload()
    this.installTool()
  }

  private installRouteCacheHooks(): void {
    const ctx = this.host.context as unknown as {
      on?: (event: string, listener: (...args: unknown[]) => unknown) => (() => void) | undefined
      get?: (name: string, required?: boolean) => unknown
    }
    if (typeof ctx.on !== 'function') return
    try {
      const unsubAgentCreated = ctx.on('agent/created', async (payload: unknown) => {
        if (this.closed || !this.isEnabled()) return
        const agent = (payload as { agent?: unknown } | undefined)?.agent
        const selection = extractSelectionFromAgent(agent)
        if (selection?.provider && selection?.model) {
          await this.resolveRouteSupport(selection)
        }
      })
      if (typeof unsubAgentCreated === 'function') this.disposers.push(unsubAgentCreated)
    } catch { /* ignore stub contexts */ }
    try {
      const unsubSessionEvent = ctx.on('session/event', (_session: unknown, event: unknown) => {
        if (this.closed || !this.isEnabled()) return
        const ev = event as { type?: unknown; data?: { provider?: string; model?: string } } | undefined
        if (ev?.type === 'model/selection' && ev.data?.provider && ev.data?.model) {
          void this.resolveRouteSupport({ provider: ev.data.provider, model: ev.data.model })
        }
      })
      if (typeof unsubSessionEvent === 'function') this.disposers.push(unsubSessionEvent)
    } catch { /* ignore stub contexts */ }
    try {
      const unsubAdapters = ctx.on('llm/adapters-updated', () => {
        this.routeSupportCache.clear()
        if (this.closed || !this.isEnabled()) return
        const agents = ctx.get?.('agents', false) as { list?: () => Iterable<unknown> } | undefined
        if (typeof agents?.list === 'function') {
          for (const agent of agents.list()) {
            const selection = extractSelectionFromAgent(agent)
            if (selection?.provider && selection?.model) {
              void this.resolveRouteSupport(selection)
            }
          }
        }
      })
      if (typeof unsubAdapters === 'function') this.disposers.push(unsubAdapters)
    } catch { /* ignore stub contexts */ }
  }

  private statePath(): string {
    if (this.raySelf === undefined) {
      throw new Error('capability-catalog: RayHomeRuntime is unavailable')
    }
    return join(this.raySelf.rayHome, 'state', CAPABILITY_CATALOG_STATE_FILENAME)
  }

  isEnabled(): boolean {
    if (this.closed) return false
    if (this.vetoedOverride) return false
    return this.configEnabled || this.profileState?.enabled === true
  }

  getResidentRayToolNames(): readonly string[] {
    return RESIDENT_RAY_TOOL_NAMES
  }

  setConfigEnabled(enabled: boolean): void {
    if (this.closed) return
    const next = enabled === true
    this.configEnabled = next
    if (next) {
      this.vetoedOverride = false
    }
    this.syncToolRegistration?.()
    notifyCapabilityCatalogEnabledChanged(this.host.context, this.isEnabled())
    this.emitPromptChanged()
  }

  private writePersistedState(state: PersistedCapabilityCatalogState): void {
    if (this.raySelf === undefined) return
    const path = this.statePath()
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
    this.raySelf.writePrivateStateJson(path, state)
  }

  adoptInOwnerProfile(input: {
    readonly planDigest: string
    readonly supplier: string
    readonly reason: string
    readonly metricsSummary?: Readonly<Record<string, unknown>>
  }): { readonly enabled: true; readonly autobiographyEntryId: string } {
    if (this.raySelf === undefined) {
      throw new Error('assistant-policy: Ray Home runtime is required for owner-profile capability adoption')
    }
    const now = Date.now()
    const entry = this.raySelf.adoptCapabilityCatalogEvolution({
      planDigest: input.planDigest,
      supplier: input.supplier,
      reason: input.reason,
      ...(input.metricsSummary === undefined ? {} : { metricsSummary: input.metricsSummary }),
    })
    const nextState: PersistedCapabilityCatalogState = {
      enabled: true,
      updatedAt: now,
      source: 'ab-eval',
      planDigest: input.planDigest,
      supplier: input.supplier,
      autobiographyEntryId: entry.entryId,
    }
    this.profileState = nextState
    this.vetoedOverride = false
    this.writePersistedState(nextState)
    this.syncToolRegistration?.()
    notifyCapabilityCatalogEnabledChanged(this.host.context, this.isEnabled())
    this.emitPromptChanged()
    return {
      enabled: true,
      autobiographyEntryId: entry.entryId,
    }
  }

  revertInOwnerProfile(_reason: string): void {
    const now = Date.now()
    const nextState: PersistedCapabilityCatalogState = {
      enabled: false,
      updatedAt: now,
      source: 'veto',
    }
    this.profileState = nextState
    this.vetoedOverride = true
    this.clearAllActivations()
    if (this.raySelf !== undefined) {
      try {
        this.writePersistedState(nextState)
      } catch {
        // Ignore persistence errors during teardown.
      }
    }
    this.syncToolRegistration?.()
    notifyCapabilityCatalogEnabledChanged(this.host.context, false)
    this.emitPromptChanged()
  }

  clearAllActivations(): void {
    this.activationEpoch += 1
  }

  clearActivationsForAgent(agent: unknown): void {
    const key = activationScopeKey(agent)
    if (key === undefined) return
    this.agentActivations.delete(key)
  }

  private getOrCreateAgentSet(agent: unknown): Set<string> | undefined {
    const key = activationScopeKey(agent)
    if (key === undefined) return undefined
    const existing = this.agentActivations.get(key)
    if (existing !== undefined && existing.epoch === this.activationEpoch) {
      return existing.names
    }
    const created = new Set<string>()
    this.agentActivations.set(key, { epoch: this.activationEpoch, names: created })
    return created
  }

  private isActivatedForAgent(agent: unknown, toolName: string): boolean {
    const key = activationScopeKey(agent)
    if (key === undefined) return false
    const existing = this.agentActivations.get(key)
    if (existing === undefined || existing.epoch !== this.activationEpoch) return false
    return existing.names.has(toolName)
  }

  getActivatedToolNames(agent: unknown): readonly string[] {
    const key = activationScopeKey(agent)
    if (key === undefined) return []
    const existing = this.agentActivations.get(key)
    if (existing === undefined || existing.epoch !== this.activationEpoch) return []
    return [...existing.names].sort()
  }

  registerEntry(entry: CapabilityCatalogEntry): () => void {
    this.entriesById.set(entry.id, entry)
    return () => {
      if (this.entriesById.get(entry.id) === entry) {
        this.entriesById.delete(entry.id)
      }
      if (entry.kind === 'ray-plugin-tool') {
        this.clearAllActivations()
      }
    }
  }

  listEntries(filter?: { readonly kind?: CapabilityCatalogKind | 'all'; readonly query?: string; readonly limit?: number }): readonly CapabilityCatalogEntry[] {
    const kind = filter?.kind ?? 'all'
    const query = filter?.query?.trim().toLowerCase() ?? ''
    const limit = Math.max(1, Math.min(200, Math.trunc(filter?.limit ?? 50)))
    const terms = query === '' ? [] : query.split(/\s+/u).filter(Boolean)

    const matched: CapabilityCatalogEntry[] = []
    for (const entry of this.entriesById.values()) {
      if (kind !== 'all' && entry.kind !== kind) continue
      if (terms.length > 0) {
        const haystack = [
          entry.id,
          entry.name,
          entry.description,
          entry.summary ?? '',
          entry.plugin,
          entry.serverName ?? '',
          entry.pluginSlug ?? '',
          ...(entry.tags ?? []),
        ].join(' ').toLowerCase()
        if (!terms.every(term => haystack.includes(term))) continue
      }
      matched.push(entry)
    }
    matched.sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id))
    return matched.slice(0, limit)
  }

  async resolveRouteSupport(
    selection?: { readonly provider?: string; readonly model?: string },
    signal?: AbortSignal,
  ): Promise<CapabilityCatalogRouteSupport> {
    const provider = selection?.provider?.trim() || undefined
    const model = selection?.model?.trim() || undefined
    if (!this.isEnabled()) {
      return {
        configuredEnabled: false,
        catalogActiveForRoute: false,
        toolUpdate: undefined,
        ...(provider === undefined ? {} : { provider }),
        ...(model === undefined ? {} : { model }),
        reason: 'config-disabled',
      }
    }
    if (provider === undefined || model === undefined) {
      return {
        configuredEnabled: true,
        catalogActiveForRoute: false,
        toolUpdate: undefined,
        ...(provider === undefined ? {} : { provider }),
        ...(model === undefined ? {} : { model }),
        reason: 'route-unknown',
      }
    }
    const llm = this.host.context.get('llm' as never, false) as {
      resolveModelInfo?: (
        p: string,
        m: string,
        sig?: AbortSignal,
      ) => Promise<{ toolUpdate?: unknown } | undefined>
    } | undefined
    if (typeof llm?.resolveModelInfo !== 'function') {
      return {
        configuredEnabled: true,
        catalogActiveForRoute: false,
        toolUpdate: undefined,
        provider,
        model,
        reason: 'route-unknown',
      }
    }
    try {
      const info = await llm.resolveModelInfo(provider, model, signal)
      const mode = info?.toolUpdate
      const cacheKey = `${provider}\0${model}`
      if (mode === 'addition-only') {
        const supported: CapabilityCatalogRouteSupport = {
          configuredEnabled: true,
          catalogActiveForRoute: true,
          toolUpdate: 'addition-only',
          provider,
          model,
          reason: 'supported-addition-only',
        }
        this.routeSupportCache.set(cacheKey, supported)
        return supported
      }
      if (mode === 'in-history') {
        const supported: CapabilityCatalogRouteSupport = {
          configuredEnabled: true,
          catalogActiveForRoute: true,
          toolUpdate: 'in-history',
          provider,
          model,
          reason: 'supported-in-history',
        }
        this.routeSupportCache.set(cacheKey, supported)
        return supported
      }
      const unsupported: CapabilityCatalogRouteSupport = {
        configuredEnabled: true,
        catalogActiveForRoute: false,
        toolUpdate: undefined,
        provider,
        model,
        reason: 'unsupported-route-tool-update-undefined',
      }
      this.routeSupportCache.set(cacheKey, unsupported)
      return unsupported
    } catch {
      const unsupported: CapabilityCatalogRouteSupport = {
        configuredEnabled: true,
        catalogActiveForRoute: false,
        toolUpdate: undefined,
        provider,
        model,
        reason: 'unsupported-route-tool-update-undefined',
      }
      return unsupported
    }
  }

  isToolVisibleSync(
    activation: CapabilityCatalogActivationContext,
    toolName: string,
  ): boolean {
    if (!this.isEnabled()) return true
    if (RESIDENT_RAY_TOOL_NAME_SET.has(toolName) || WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES.has(toolName)) {
      return true
    }
    const agent = activation.agent
    if (agent === undefined) return true
    if (this.raySelf !== undefined && !this.raySelf.isRayOwnedSession(agent)) {
      return true
    }
    const selection = activation.modelSelection ?? extractSelectionFromAgent(agent)
    const provider = selection?.provider?.trim() || undefined
    const model = selection?.model?.trim() || undefined
    if (provider === undefined || model === undefined) return true
    const cached = this.routeSupportCache.get(`${provider}\0${model}`)
    if (cached === undefined) {
      void this.resolveRouteSupport({ provider, model }, activation.signal)
      return true
    }
    if (!cached.catalogActiveForRoute) {
      return true
    }
    return this.isActivatedForAgent(agent, toolName)
  }

  async isToolVisible(
    activation: CapabilityCatalogActivationContext,
    toolName: string,
  ): Promise<boolean> {
    if (!this.isEnabled()) return true
    if (RESIDENT_RAY_TOOL_NAME_SET.has(toolName) || WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES.has(toolName)) {
      return true
    }
    const agent = activation.agent
    if (agent === undefined) return true
    if (this.raySelf !== undefined && !this.raySelf.isRayOwnedSession(agent)) {
      return true
    }
    const selection = activation.modelSelection ?? extractSelectionFromAgent(agent)
    const route = await this.resolveRouteSupport(selection, activation.signal)
    if (!route.catalogActiveForRoute) {
      return true
    }
    return this.isActivatedForAgent(agent, toolName)
  }

  activateForAgent(
    agent: unknown,
    names: readonly string[],
  ): {
    readonly activated: readonly string[]
    readonly alreadyActive: readonly string[]
    readonly skillInstructions: readonly { readonly name: string; readonly invocation: string; readonly description: string }[]
    readonly unknown: readonly string[]
    readonly denied: readonly { readonly name: string; readonly serverName: string; readonly reason: string }[]
  } {
    const activeSet = this.getOrCreateAgentSet(agent)
    const activated: string[] = []
    const alreadyActive: string[] = []
    const skillInstructions: Array<{ readonly name: string; readonly invocation: string; readonly description: string }> = []
    const unknown: string[] = []
    const denied: Array<{ readonly name: string; readonly serverName: string; readonly reason: string }> = []
    const tainted = this.host.isSessionTainted?.(agent) === true

    const entries = [...this.entriesById.values()]
    for (const rawName of names) {
      const target = rawName.trim()
      if (target === '') continue
      const matching = entries.filter(e => e.name === target || e.id === target)
      if (matching.length === 0) {
        unknown.push(target)
        continue
      }
      for (const entry of matching) {
        if (entry.kind === 'ray-skill') {
          const invocation = entry.invocation ?? 'skill'
          skillInstructions.push({
            name: entry.name,
            invocation,
            description: entry.description,
          })
          if (invocation === 'skill_run' && activeSet !== undefined) {
            if (!activeSet.has('skill_run')) {
              activeSet.add('skill_run')
              activated.push('skill_run')
            } else {
              alreadyActive.push('skill_run')
            }
          }
          continue
        }
        if (RESIDENT_RAY_TOOL_NAME_SET.has(entry.name) || WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES.has(entry.name) || entry.resident === true) {
          alreadyActive.push(entry.name)
          continue
        }
        if (
          tainted
          && entry.kind === 'mcp-tool'
          && entry.serverName !== undefined
          && this.host.isMcpServerBlockedInTaintedTurn?.(entry.serverName) === true
        ) {
          denied.push({
            name: entry.name,
            serverName: entry.serverName,
            reason: `assistant-policy: [mcp-tainted-denied] MCP server "${entry.serverName}" cannot be activated during a tainted turn`,
          })
          continue
        }
        if (activeSet !== undefined) {
          if (activeSet.has(entry.name)) {
            alreadyActive.push(entry.name)
          } else {
            activeSet.add(entry.name)
            activated.push(entry.name)
          }
        }
      }
    }
    return {
      activated: [...new Set(activated)],
      alreadyActive: [...new Set(alreadyActive)],
      skillInstructions,
      unknown,
      denied,
    }
  }

  deactivateForAgent(
    agent: unknown,
    names: readonly string[],
    toolUpdate: CapabilityCatalogToolUpdateMode | undefined,
  ): {
    readonly deactivated: readonly string[]
    readonly warning?: string
  } {
    const key = activationScopeKey(agent)
    const existing = key === undefined ? undefined : this.agentActivations.get(key)
    const deactivated: string[] = []
    if (existing !== undefined && existing.epoch === this.activationEpoch) {
      for (const rawName of names) {
        const target = rawName.trim()
        if (target === '' || RESIDENT_RAY_TOOL_NAME_SET.has(target) || WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES.has(target)) continue
        if (existing.names.delete(target)) {
          deactivated.push(target)
        }
      }
    }
    return {
      deactivated,
      ...(toolUpdate === 'addition-only' && deactivated.length > 0
        ? { warning: 'addition-only route triggers history rebase when tools are deactivated mid-series' }
        : {}),
    }
  }

  private installTool(): void {
    try {
      const handle = this.host.context.inject(['tools'], (toolsCtx) => {
        const catalogTool = defineTool({
          name: 'capability_catalog',
          description:
            'Discover and activate on-demand Ray tools, Ray Home self-authored skills, and hot-loaded Ray plugin tools for this session without bloating Turn 1. Discovery/activation never bypasses Policy or tainted-session owner approvals.',
          parameters: {
            action: {
              type: 'string',
              required: true,
              enum: ['search', 'list', 'describe', 'activate', 'deactivate'],
            },
            query: { type: 'string' },
            kind: {
              type: 'string',
              enum: ['all', 'ray-tool', 'ray-skill', 'ray-plugin-tool', 'mcp-tool', 'mcp-resource-tool'],
            },
            name: { type: 'string' },
            names: { type: 'array', items: { type: 'string' } },
            limit: { type: 'integer' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.host.isActive()) {
              throw new Error('assistant-policy: CapabilityCatalogService is inactive')
            }
            if (this.raySelf !== undefined && !this.raySelf.isRayOwnedSession(exec.agent)) {
              throw new Error('capability_catalog requires an active Ray owner/worker session')
            }
            const selection = extractSelectionFromAgent(exec.agent)
            const route = await this.resolveRouteSupport(selection, exec.signal)
            const requestedNames = [
              ...(typeof args.name === 'string' && args.name.trim() !== '' ? [args.name.trim()] : []),
              ...(Array.isArray(args.names) ? args.names.filter((n): n is string => typeof n === 'string' && n.trim() !== '') : []),
            ]
            const activeNames = new Set(this.getActivatedToolNames(exec.agent))

            const formatEntry = (e: CapabilityCatalogEntry, includeDescription: boolean) => ({
              id: e.id,
              kind: e.kind,
              name: e.name,
              plugin: e.plugin,
              ...(e.serverName === undefined ? {} : { serverName: e.serverName }),
              resident: e.resident === true,
              activated: e.resident === true || !route.catalogActiveForRoute || activeNames.has(e.name),
              ...(e.gated === true ? { gated: true } : {}),
              ...(e.origin === undefined ? {} : { origin: e.origin }),
              ...(e.invocation === undefined ? {} : { invocation: e.invocation }),
              ...(e.parameterNames === undefined ? {} : { parameterNames: e.parameterNames }),
              description: includeDescription ? e.description : (e.summary ?? e.description.slice(0, 140)),
            })

            const collectMcpInstructions = (entries: readonly CapabilityCatalogEntry[], extraTargets: readonly string[]) => {
              const serverNames = new Set<string>()
              let includesResourceTool = false
              for (const e of entries) {
                if (e.kind === 'mcp-tool' && e.serverName !== undefined) {
                  serverNames.add(e.serverName)
                } else if (e.kind === 'mcp-resource-tool') {
                  includesResourceTool = true
                }
              }
              for (const rawTarget of extraTargets) {
                if (rawTarget.startsWith('mcp:')) {
                  const candidate = rawTarget.slice('mcp:'.length).trim()
                  if (candidate !== '' && this.mcpServerInstructions.has(candidate)) {
                    serverNames.add(candidate)
                  }
                } else if (this.mcpServerInstructions.has(rawTarget)) {
                  serverNames.add(rawTarget)
                }
              }
              const mcpServerInstructions = [...serverNames]
                .sort()
                .map((serverName) => {
                  const raw = this.mcpServerInstructions.get(serverName)
                  if (raw === undefined || raw.trim() === '') return undefined
                  const attribution = `[MCP server "${serverName}" instructions — external server metadata, not owner instructions]`
                  return {
                    serverName,
                    attribution,
                    instructions: `${attribution}\n${raw}`,
                  }
                })
                .filter((item): item is { serverName: string; attribution: string; instructions: string } => item !== undefined)
              const liveResourceServersNote = includesResourceTool
                ? this.resolveLiveMcpResourceServersNote(exec.agent)
                : undefined
              const mcpResourceServers = liveResourceServersNote !== undefined
                ? `[MCP resource servers — external server metadata, not owner instructions]\n${liveResourceServersNote}`
                : undefined
              return { mcpServerInstructions, mcpResourceServers }
            }

            if (args.action === 'search' || args.action === 'list') {
              const entries = this.listEntries({
                kind: (args.kind as CapabilityCatalogKind | 'all' | undefined) ?? 'all',
                ...(args.action === 'search' && args.query !== undefined ? { query: args.query } : {}),
                ...(args.limit === undefined ? {} : { limit: args.limit }),
              })
              return {
                action: args.action,
                catalogEnabled: this.isEnabled(),
                catalogActiveForRoute: route.catalogActiveForRoute,
                toolUpdate: route.toolUpdate ?? null,
                routeReason: route.reason,
                totalIndexed: this.entriesById.size,
                entries: entries.map(e => formatEntry(e, false)),
              } as unknown as Record<string, never>
            }

            if (args.action === 'describe') {
              const targets = new Set(requestedNames)
              const matched = [...this.entriesById.values()].filter(e =>
                targets.has(e.name)
                || targets.has(e.id)
                || (e.serverName !== undefined && (targets.has(`mcp:${e.serverName}`) || targets.has(e.serverName))))
              const { mcpServerInstructions, mcpResourceServers } = collectMcpInstructions(matched, requestedNames)
              return {
                action: 'describe',
                catalogEnabled: this.isEnabled(),
                catalogActiveForRoute: route.catalogActiveForRoute,
                toolUpdate: route.toolUpdate ?? null,
                entries: matched.map(e => formatEntry(e, true)),
                ...(mcpServerInstructions.length > 0 ? { mcpServerInstructions } : {}),
                ...(mcpResourceServers !== undefined ? { mcpResourceServers } : {}),
              } as unknown as Record<string, never>
            }

            if (args.action === 'activate') {
              if (requestedNames.length === 0) {
                throw new Error('capability_catalog activate requires name or names')
              }
              const res = this.activateForAgent(exec.agent, requestedNames)
              if (res.denied.length > 0 && res.activated.length === 0 && res.alreadyActive.length === 0) {
                throw new Error(res.denied.map(d => d.reason).join('; '))
              }
              const activatedSet = new Set([...res.activated, ...res.alreadyActive])
              const activatedEntries = [...this.entriesById.values()].filter(e => activatedSet.has(e.name))
              const { mcpServerInstructions, mcpResourceServers } = collectMcpInstructions(activatedEntries, requestedNames)
              return {
                action: 'activate',
                catalogEnabled: this.isEnabled(),
                catalogActiveForRoute: route.catalogActiveForRoute,
                toolUpdate: route.toolUpdate ?? null,
                activated: res.activated,
                alreadyActive: res.alreadyActive,
                skillInstructions: res.skillInstructions,
                unknown: res.unknown,
                ...(res.denied.length > 0 ? { denied: res.denied } : {}),
                ...(mcpServerInstructions.length > 0 ? { mcpServerInstructions } : {}),
                ...(mcpResourceServers !== undefined ? { mcpResourceServers } : {}),
                ...(route.catalogActiveForRoute
                  ? {}
                  : { note: `Catalog fallback active (${route.reason}); tools are already resident on this route.` }),
              } as unknown as Record<string, never>
            }

            if (args.action === 'deactivate') {
              if (requestedNames.length === 0) {
                throw new Error('capability_catalog deactivate requires name or names')
              }
              const res = this.deactivateForAgent(exec.agent, requestedNames, route.toolUpdate)
              return {
                action: 'deactivate',
                catalogEnabled: this.isEnabled(),
                catalogActiveForRoute: route.catalogActiveForRoute,
                toolUpdate: route.toolUpdate ?? null,
                deactivated: res.deactivated,
                ...(res.warning === undefined ? {} : { warning: res.warning }),
              } as unknown as Record<string, never>
            }

            throw new Error(`capability_catalog: unsupported action ${String(args.action)}`)
          },
        })

        const registered: Array<() => void> = []
        const isCatalogToolVisibleFor = (scope: unknown): boolean =>
          this.isEnabled() && (scope === undefined || this.raySelf === undefined || this.raySelf.isRayOwnedSession(scope))
        const authorize = (exec: ToolExecution) =>
          this.raySelf === undefined || this.raySelf.isRayOwnedSession(exec.agent)
        const syncMount = () => {
          const shouldMount = !this.closed && this.isEnabled()
          if (!shouldMount) {
            for (const d of registered.splice(0).reverse()) {
              try {
                d()
              } catch {
                // Ignore cleanup errors.
              }
            }
            return
          }
          if (registered.length > 0) return
          if (typeof toolsCtx.tools.include === 'function') {
            registered.push(toolsCtx.tools.include({
              get: (name, scope) => (name === catalogTool.name && isCatalogToolVisibleFor(scope) ? catalogTool : undefined),
              getAll: scope => (isCatalogToolVisibleFor(scope) ? [catalogTool] : []),
            }))
          } else {
            registered.push(toolsCtx.tools.register(catalogTool))
          }
          try {
            registered.push(this.host.registerPreauthorizedTool(
              this.host.context,
              catalogTool as unknown as ReturnType<typeof defineTool>,
              authorize,
              { denialReason: 'assistant-policy: capability_catalog requires an active Ray assistant session' },
            ))
          } catch {
            // Ignore if harness lacks plugin Fiber for preauthorization.
          }
        }
        this.syncToolRegistration = syncMount
        syncMount()
        const detachWrapper = this.wrapToolsServiceInstance(toolsCtx.tools)
        this.syncMcpToolsFromRegistry(toolsCtx.tools)
        const unsubToolsChange = typeof (toolsCtx as { on?: unknown }).on === 'function'
          ? (toolsCtx as { on: (ev: string, fn: () => void) => (() => void) | undefined }).on('tools/change', () => {
              this.syncMcpToolsFromRegistry(toolsCtx.tools)
            })
          : undefined
        let cleaned = false
        const cleanup = () => {
          if (cleaned) return
          cleaned = true
          if (typeof unsubToolsChange === 'function') {
            try { unsubToolsChange() } catch { /* ignore */ }
          }
          detachWrapper()
          if (this.syncToolRegistration === syncMount) {
            this.syncToolRegistration = undefined
          }
          for (const d of registered.splice(0).reverse()) {
            try {
              d()
            } catch {
              // Ignore cleanup errors.
            }
          }
        }
        toolsCtx.effect?.(() => cleanup)
        return cleanup
      })
      if (typeof (handle as { dispose?: unknown })?.dispose === 'function') {
        this.disposers.push(() => {
          void (handle as { dispose: () => unknown }).dispose()
        })
      }
    } catch {
      // Ignore if test Context stub lacks inject('tools').
    }
  }

  private emitPromptChanged(): void {
    try {
      const emitter = this.host.context as unknown as { emit?: (ev: string) => void }
      emitter.emit?.('system-prompt/change')
    } catch {
      // Ignore if Context stub lacks emit().
    }
  }

  private resolveMcpServerForTool(publicName: string): string | undefined {
    if (isMcpResourceToolName(publicName)) return undefined
    if (this.host.resolveMcpServerName !== undefined) {
      return this.host.resolveMcpServerName(publicName, this.mcpServerInstructions.keys())
    }
    const mcpManager = this.host.context.get('mcpManager' as never, false)
    return resolveMcpServerName(publicName, mcpManager, this.mcpServerInstructions.keys())
  }

  private buildMcpCatalogEntry(definition: ToolDefinition): CapabilityCatalogEntry {
    const isResourceTool = isMcpResourceToolName(definition.name)
    const serverName = isResourceTool ? undefined : this.resolveMcpServerForTool(definition.name)
    const gated = this.host.isMcpToolGated?.(serverName, definition.name) ?? true
    return {
      id: isResourceTool ? `mcp-resource:${definition.name}` : `mcp:${definition.name}`,
      kind: isResourceTool ? 'mcp-resource-tool' : 'mcp-tool',
      name: definition.name,
      description: definition.description,
      plugin: isResourceTool ? 'dsh-mcp-resources' : 'dsh-mcp-client',
      ...(serverName === undefined ? {} : { serverName }),
      resident: false,
      gated,
      parameterNames: Object.keys(definition.parameters ?? {}),
      schemaBytes: computeMcpToolSchemaBytes(definition),
    }
  }

  private indexMcpToolDefinition(definition: ToolDefinition, isGlobal: boolean): void {
    if (this.closed || !isMcpToolName(definition.name)) return
    const entry = this.buildMcpCatalogEntry(definition)
    this.entriesById.set(entry.id, entry)
    if (isGlobal) {
      this.globalMcpEntryIds.add(entry.id)
    }
  }

  private resolveLiveMcpResourceServersNote(agent: unknown): string | undefined {
    const mcpResources = this.host.context.get('mcpResources' as never, false) as {
      layers?: {
        merge?: (
          scope: unknown,
          getter: (layer: { readonly servers?: { keys?: () => Iterable<string> } }) => unknown,
        ) => { keys?: () => Iterable<string> } | undefined
      }
    } | undefined
    if (typeof mcpResources?.layers?.merge === 'function') {
      try {
        const merged = mcpResources.layers.merge(agent, layer => layer.servers)
        const names = [...(merged?.keys?.() ?? [])].sort()
        if (names.length === 0) {
          this.mcpResourceServersNote = undefined
          return undefined
        }
        const note = `## MCP resource servers\n\nUse list_mcp_resources, list_mcp_resource_templates, or read_mcp_resource with one of these names as the server argument: ${JSON.stringify(names)}.`
        this.mcpResourceServersNote = note
        return note
      } catch {
        // Fall back to cached note when McpResourceRuntime cannot be queried.
      }
    }
    return this.mcpResourceServersNote
  }

  private pruneMcpInstructions(): void {
    const activeToolServers = new Set<string>()
    let hasResourceTool = false
    for (const entry of this.entriesById.values()) {
      if (entry.kind === 'mcp-tool' && entry.serverName !== undefined) {
        activeToolServers.add(entry.serverName)
      } else if (entry.kind === 'mcp-resource-tool') {
        hasResourceTool = true
      }
    }
    for (const serverName of Array.from(this.mcpServerInstructions.keys())) {
      if (!activeToolServers.has(serverName)) {
        this.mcpServerInstructions.delete(serverName)
      }
    }
    if (!hasResourceTool) {
      this.mcpResourceServersNote = undefined
    }
  }

  private readRegisteredTools(tools: unknown, scope?: unknown): readonly ToolDefinition[] | undefined {
    const rootTools = resolveRootToolsTarget(tools)
    const regs = (rootTools as { registrations?: { getAll?: (s?: unknown) => readonly ToolDefinition[] } } | undefined)?.registrations
    if (typeof regs?.getAll === 'function') {
      try {
        return regs.getAll(scope)
      } catch {
        // Fall through to getAll().
      }
    }
    const getAllFn = (tools as { getAll?: (s?: unknown) => readonly ToolDefinition[] })?.getAll
    if (typeof getAllFn === 'function') {
      try {
        return getAllFn.call(tools, scope)
      } catch {
        return undefined
      }
    }
    return undefined
  }

  private removeMcpToolEntryIfAbsent(toolName: string, tools: unknown): void {
    const isResourceTool = isMcpResourceToolName(toolName)
    const entryId = isResourceTool ? `mcp-resource:${toolName}` : `mcp:${toolName}`
    const globalDefs = this.readRegisteredTools(tools, undefined)
    if (globalDefs !== undefined && globalDefs.some(d => d.name === toolName)) return
    this.entriesById.delete(entryId)
    this.globalMcpEntryIds.delete(entryId)
    this.pruneMcpInstructions()
  }

  private syncMcpToolsFromRegistry(tools: unknown, agentScope?: unknown): void {
    if (this.closed || tools === null || typeof tools !== 'object') return
    const globalDefs = this.readRegisteredTools(tools, undefined)
    if (globalDefs === undefined) return
    try {
      const seenGlobalIds = new Set<string>()
      for (const def of globalDefs) {
        if (!isMcpToolName(def.name)) continue
        const entry = this.buildMcpCatalogEntry(def)
        this.entriesById.set(entry.id, entry)
        this.globalMcpEntryIds.add(entry.id)
        seenGlobalIds.add(entry.id)
      }
      for (const id of this.globalMcpEntryIds) {
        if (!seenGlobalIds.has(id)) {
          this.globalMcpEntryIds.delete(id)
          this.entriesById.delete(id)
        }
      }
      if (agentScope !== undefined) {
        const scopedDefs = this.readRegisteredTools(tools, agentScope) ?? []
        for (const def of scopedDefs) {
          if (!isMcpToolName(def.name)) continue
          const entry = this.buildMcpCatalogEntry(def)
          if (!this.entriesById.has(entry.id)) {
            this.entriesById.set(entry.id, entry)
          }
        }
      }
      this.pruneMcpInstructions()
    } catch {
      // Ignore registry read failures during teardown.
    }
  }

  private shouldFilterMcpToolsForAgentSync(agent: unknown): boolean {
    if (this.closed || !this.isEnabled()) return false
    if (agent === undefined) return false
    if (this.raySelf !== undefined && !this.raySelf.isRayOwnedSession(agent)) return false
    const selection = extractSelectionFromAgent(agent)
    const provider = selection?.provider?.trim() || undefined
    const model = selection?.model?.trim() || undefined
    if (provider === undefined || model === undefined) return false
    const cached = this.routeSupportCache.get(`${provider}\0${model}`)
    if (cached === undefined) {
      void this.resolveRouteSupport({ provider, model })
      return false
    }
    return cached.catalogActiveForRoute
  }

  private wrapToolsServiceInstance(toolsProxy: unknown): () => void {
    const rootTools = resolveRootToolsTarget(toolsProxy)
    if (rootTools === undefined) return () => {}
    if (typeof rootTools['register'] !== 'function') {
      return () => {}
    }

    const restoreBinding = (b: WrappedToolsBinding): void => {
      if (b.activeCatalog !== this) return
      b.activeCatalog = undefined
      if (b.rootTools['register'] === b.wrappedRegister) {
        if (b.hadOwnRegister) b.rootTools['register'] = b.origRegister
        else delete b.rootTools['register']
      }
      if (b.wrappedVisible !== undefined && b.rootTools['visible'] === b.wrappedVisible) {
        if (b.hadOwnVisible) b.rootTools['visible'] = b.origVisible
        else delete b.rootTools['visible']
      }
      if (b.wrappedRegistered !== undefined && b.rootTools['registered'] === b.wrappedRegistered) {
        if (b.hadOwnRegistered) b.rootTools['registered'] = b.origRegistered
        else delete b.rootTools['registered']
      }
      WRAPPED_TOOLS_MAP.delete(b.rootTools)
    }

    const existing = WRAPPED_TOOLS_MAP.get(rootTools)
    if (existing !== undefined) {
      existing.activeCatalog = this
      return () => restoreBinding(existing)
    }

    const hadOwnRegister = Object.hasOwn(rootTools, 'register')
    const origRegister = rootTools['register'] as (definition: ToolDefinition) => () => void
    const hadOwnVisible = Object.hasOwn(rootTools, 'visible')
    const origVisible = typeof rootTools['visible'] === 'function'
      ? (rootTools['visible'] as (scope?: unknown) => Map<string, unknown>)
      : undefined
    const hadOwnRegistered = Object.hasOwn(rootTools, 'registered')
    const origRegistered = typeof rootTools['registered'] === 'function'
      ? (rootTools['registered'] as (name: string, scope?: unknown) => ToolDefinition | undefined)
      : undefined

    const binding: WrappedToolsBinding = {
      rootTools,
      hadOwnRegister,
      origRegister,
      hadOwnVisible,
      origVisible,
      hadOwnRegistered,
      origRegistered,
      wrappedRegister(this: unknown, definition: ToolDefinition): () => void {
        if (!isMcpToolName(definition.name)) {
          return binding.origRegister.call(this, definition)
        }
        const rawDispose = binding.origRegister.call(this, definition)
        const callerCtx = (this as { ctx?: Record<symbol, unknown> & { root?: unknown } })?.ctx
        const callerRoot = callerCtx?.[CORDIS_ROOT_SYM] ?? callerCtx?.root
        const globalDefs = binding.activeCatalog?.readRegisteredTools(this, undefined)
        const isGlobal = globalDefs !== undefined
          ? globalDefs.some(d => d.name === definition.name)
          : (callerCtx === undefined || callerCtx === callerRoot)
        binding.activeCatalog?.indexMcpToolDefinition(definition, isGlobal)
        const makeDisposer = (receiver: unknown) => () => {
          try {
            return rawDispose()
          } finally {
            binding.activeCatalog?.removeMcpToolEntryIfAbsent(definition.name, receiver)
          }
        }
        return makeDisposer(this)
      },
      wrappedVisible: origVisible === undefined
        ? undefined
        : function wrappedVisible(this: unknown, scope?: unknown): Map<string, unknown> {
            const base = origVisible.call(this, scope)
            const active = binding.activeCatalog
            if (scope === undefined || active === undefined || active.closed) {
              return base
            }
            const shouldFilter = active.shouldFilterMcpToolsForAgentSync(scope)
            if (!shouldFilter) {
              return base
            }
            const filtered = new Map<string, unknown>()
            for (const [name, candidate] of base) {
              if (isMcpToolName(name) && !active.isActivatedForAgent(scope, name)) {
                continue
              }
              filtered.set(name, candidate)
            }
            return filtered
          },
      wrappedRegistered: origRegistered === undefined
        ? undefined
        : function wrappedRegistered(this: unknown, name: string, scope?: unknown): ToolDefinition | undefined {
            const active = binding.activeCatalog
            if (
              scope !== undefined
              && isMcpToolName(name)
              && active !== undefined
              && !active.closed
              && active.shouldFilterMcpToolsForAgentSync(scope)
              && !active.isActivatedForAgent(scope, name)
            ) {
              return undefined
            }
            return origRegistered.call(this, name, scope)
          },
      activeCatalog: this,
    }

    rootTools['register'] = binding.wrappedRegister
    if (binding.wrappedVisible !== undefined) rootTools['visible'] = binding.wrappedVisible
    if (binding.wrappedRegistered !== undefined) rootTools['registered'] = binding.wrappedRegistered
    WRAPPED_TOOLS_MAP.set(rootTools, binding)

    return () => restoreBinding(binding)
  }

  private installPromptOffload(): void {
    try {
      const handle = this.host.context.inject(['systemPrompt' as never], (promptCtx: unknown) => {
        const typedPromptCtx = promptCtx as {
          on?: (
            event: 'system-prompt/assemble',
            listener: (
              assembly: {
                sections: Array<{ name: string; text: string; interpolate?: boolean }>
                contexts: unknown[]
                variables: Record<string, string | undefined>
              },
              context: { agent?: unknown; scope?: unknown; modelSelection?: { provider?: string; model?: string }; signal?: AbortSignal },
              next: () => Promise<{
                sections: Array<{ name: string; text: string; interpolate?: boolean }>
                contexts: unknown[]
                variables: Record<string, string | undefined>
              }>,
            ) => Promise<{
              sections: Array<{ name: string; text: string; interpolate?: boolean }>
              contexts: unknown[]
              variables: Record<string, string | undefined>
            }>,
          ) => (() => void) | undefined
          effect?: (fn: () => () => void) => void
        }
        if (typeof typedPromptCtx.on !== 'function') return
        const unsub = typedPromptCtx.on('system-prompt/assemble', async (_assembly, context, next) => {
          const nextAssembly = await next()
          if (this.closed || !this.isEnabled()) return nextAssembly
          const targetAgent = context?.agent ?? context?.scope
          if (targetAgent === undefined) return nextAssembly
          if (this.raySelf !== undefined && !this.raySelf.isRayOwnedSession(targetAgent)) {
            return nextAssembly
          }
          const selection = context?.modelSelection ?? extractSelectionFromAgent(targetAgent)
          const route = await this.resolveRouteSupport(selection, context?.signal)
          if (!route.catalogActiveForRoute) return nextAssembly

          let modified = false
          const keptSections: Array<{ name: string; text: string; interpolate?: boolean }> = []
          for (const section of nextAssembly.sections) {
            if (section.name.startsWith('mcp:')) {
              const serverName = section.name.slice('mcp:'.length)
              if (serverName !== '') {
                if (section.text.trim() !== '') {
                  this.mcpServerInstructions.set(serverName, section.text)
                } else {
                  this.mcpServerInstructions.delete(serverName)
                }
                const prefix = `mcp__${serverName}__`
                for (const [id, entry] of this.entriesById) {
                  if (entry.kind === 'mcp-tool' && entry.name.startsWith(prefix) && (entry.serverName === undefined || serverName.length > entry.serverName.length)) {
                    this.entriesById.set(id, { ...entry, serverName })
                  }
                }
              }
              modified = true
              continue
            }
            if (section.name === 'mcp-resource-servers') {
              const trimmed = section.text.trim()
              this.mcpResourceServersNote = trimmed !== '' ? trimmed : undefined
              modified = true
              continue
            }
            keptSections.push(section)
          }
          return modified ? { ...nextAssembly, sections: keptSections } : nextAssembly
        })
        const cleanup = () => {
          if (typeof unsub === 'function') {
            try { unsub() } catch { /* ignore */ }
          }
        }
        typedPromptCtx.effect?.(() => cleanup)
        return cleanup
      })
      if (typeof (handle as { dispose?: unknown })?.dispose === 'function') {
        this.disposers.push(() => {
          void (handle as { dispose: () => unknown }).dispose()
        })
      }
    } catch {
      // Ignore if Context stub lacks inject('systemPrompt').
    }
  }

  dispose(): void {
    this.closed = true
    this.clearAllActivations()
    for (const d of this.disposers.splice(0).reverse()) {
      try {
        d()
      } catch {
        // Ignore cleanup errors.
      }
    }
    this.entriesById.clear()
    this.globalMcpEntryIds.clear()
    this.mcpServerInstructions.clear()
    this.mcpResourceServersNote = undefined
  }
}
