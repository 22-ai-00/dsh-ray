import { existsSync, mkdirSync, readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import { defineTool, type ToolDefinition, type ToolExecution } from '@deepseek-ai/dsh-tools'
import {
  RESIDENT_RAY_TOOL_NAMES,
  RESIDENT_RAY_TOOL_NAME_SET,
  WORKER_ONLY_RESIDENT_RAY_TOOL_NAMES,
  attachCapabilityCatalogPort,
  notifyCapabilityCatalogEnabledChanged,
  type CapabilityCatalogActivationContext,
  type CapabilityCatalogEntry,
  type CapabilityCatalogKind,
  type CapabilityCatalogRouteSupport,
  type CapabilityCatalogServicePort,
  type CapabilityCatalogToolUpdateMode,
} from '@dsh-ray/assistant-growth-contract'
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

    this.installTool()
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
      if (mode === 'addition-only') {
        return {
          configuredEnabled: true,
          catalogActiveForRoute: true,
          toolUpdate: 'addition-only',
          provider,
          model,
          reason: 'supported-addition-only',
        }
      }
      if (mode === 'in-history') {
        return {
          configuredEnabled: true,
          catalogActiveForRoute: true,
          toolUpdate: 'in-history',
          provider,
          model,
          reason: 'supported-in-history',
        }
      }
      return {
        configuredEnabled: true,
        catalogActiveForRoute: false,
        toolUpdate: undefined,
        provider,
        model,
        reason: 'unsupported-route-tool-update-undefined',
      }
    } catch {
      return {
        configuredEnabled: true,
        catalogActiveForRoute: false,
        toolUpdate: undefined,
        provider,
        model,
        reason: 'unsupported-route-tool-update-undefined',
      }
    }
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
  } {
    const activeSet = this.getOrCreateAgentSet(agent)
    const activated: string[] = []
    const alreadyActive: string[] = []
    const skillInstructions: Array<{ readonly name: string; readonly invocation: string; readonly description: string }> = []
    const unknown: string[] = []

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
              enum: ['all', 'ray-tool', 'ray-skill', 'ray-plugin-tool'],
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
              resident: e.resident === true,
              activated: e.resident === true || !route.catalogActiveForRoute || activeNames.has(e.name),
              ...(e.gated === true ? { gated: true } : {}),
              ...(e.origin === undefined ? {} : { origin: e.origin }),
              ...(e.invocation === undefined ? {} : { invocation: e.invocation }),
              ...(e.parameterNames === undefined ? {} : { parameterNames: e.parameterNames }),
              description: includeDescription ? e.description : (e.summary ?? e.description.slice(0, 140)),
            })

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
              const matched = [...this.entriesById.values()].filter(e => targets.has(e.name) || targets.has(e.id))
              return {
                action: 'describe',
                catalogEnabled: this.isEnabled(),
                catalogActiveForRoute: route.catalogActiveForRoute,
                toolUpdate: route.toolUpdate ?? null,
                entries: matched.map(e => formatEntry(e, true)),
              } as unknown as Record<string, never>
            }

            if (args.action === 'activate') {
              if (requestedNames.length === 0) {
                throw new Error('capability_catalog activate requires name or names')
              }
              const res = this.activateForAgent(exec.agent, requestedNames)
              return {
                action: 'activate',
                catalogEnabled: this.isEnabled(),
                catalogActiveForRoute: route.catalogActiveForRoute,
                toolUpdate: route.toolUpdate ?? null,
                activated: res.activated,
                alreadyActive: res.alreadyActive,
                skillInstructions: res.skillInstructions,
                unknown: res.unknown,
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
        const when = (activation: { agent?: unknown }) =>
          this.isEnabled() && (this.raySelf === undefined || this.raySelf.isRayOwnedSession(activation.agent))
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
          registered.push(toolsCtx.tools.register(catalogTool, { when }))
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
        const cleanup = () => {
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
  }
}
