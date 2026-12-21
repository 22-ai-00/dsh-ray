import type { Context } from '@deepseek-ai/cordis'
import type { AdapterRegistrationHandle, LlmConfigurableProvider, LlmRuntime } from '@deepseek-ai/dsh-llm'
import { resolveInvocationSandboxMode, type TurnIsolationScopeProvider } from '@dsh-ray/assistant-isolation'
import { createAgentLoopRequestAttestor, registerLlmRouteCapability, type ToolCallMode } from '@dsh-ray/llm-route-capabilities'
import {
  ACP_PROVIDER_ROUTES,
  AGY_PROVIDER_ROUTE,
  probeAcpReadiness,
  probeTraexReadiness,
  redactDiagnostic,
  TRAEX_PROVIDER_ROUTE,
  TraexAcpAdapter,
  type AcpImageAttachmentReader,
  type AcpProviderRoute,
  type AcpReadinessProbeOptions,
  type TraexReadinessProbeOptions,
} from './adapter.js'
import { buildAgyArgs, SAFE_TRAEX_ARGS, type AcpBackend, type TraexAcpPromptImage } from './acp-client.js'
import {
  AGY_MAX_PROMPT_BYTES_CEILING,
  Config,
  DEFAULT_AGY_CONTEXT_WINDOW,
  DEFAULT_AGY_MAX_PROMPT_BYTES,
  DEFAULT_MAX_REQUEST_IMAGE_BYTES,
  hasOnlyVolatileConfigChanges,
  normalizeConfig,
  TRAEX_ACP_VOLATILE_FIELDS,
  type AcpCwdMode,
  type AgySessionMode,
  type TraexAcpProviderConfig,
  type TraexSessionMode,
} from './config.js'
import type { BuiltAcpPrompt, ImageAttachmentRef } from './prompt.js'
import type { LiveSessionLookup } from './session-cwd.js'
import { version } from './version.js'

export const name = 'dsh-ray-traex-acp-provider'
export const inject = ['llm', 'sessions', 'agents']

export {
  ACP_PROVIDER_ROUTES,
  AGY_MAX_PROMPT_BYTES_CEILING,
  AGY_PROVIDER_ROUTE,
  buildAgyArgs,
  Config,
  DEFAULT_AGY_CONTEXT_WINDOW,
  DEFAULT_AGY_MAX_PROMPT_BYTES,
  DEFAULT_MAX_REQUEST_IMAGE_BYTES,
  hasOnlyVolatileConfigChanges,
  normalizeConfig,
  probeAcpReadiness,
  probeTraexReadiness,
  SAFE_TRAEX_ARGS,
  TRAEX_ACP_VOLATILE_FIELDS,
  TRAEX_PROVIDER_ROUTE,
  TraexAcpAdapter,
  version,
}
export { AGY_DSH_RELAY_AGENT_NAME } from './agy-agent-dir.js'
export { AGY_DSH_MCP_SERVER_NAME, AgyLoopbackMcpServer } from './agy-mcp-server.js'
export { AgyNativePool } from './agy-pool.js'
export { CatalogObservationCache, catalogCacheKey, DEFAULT_CATALOG_CACHE_TTL_MS } from './catalog-cache.js'
export { resolveAcpCommand } from './command-resolve.js'
export { ACP_USAGE_DSH_MAPPING_GATE } from './acp-client.js'
export type { CatalogCacheKeyParts, CachedCatalog } from './catalog-cache.js'
export type { AcpCommandResolver, ResolveAcpCommandOptions } from './command-resolve.js'
export type {
  AcpBackend,
  AcpCwdMode,
  AcpImageAttachmentReader,
  AcpProviderRoute,
  AcpReadinessProbeOptions,
  AgySessionMode,
  BuiltAcpPrompt,
  ImageAttachmentRef,
  TraexAcpPromptImage,
  TraexReadinessProbeOptions,
  TraexAcpProviderConfig,
  TraexSessionMode,
}

function registerConfigurableRoutes(ctx: Context, llm: LlmRuntime): (() => void) | undefined {
  const register = (llm as { registerConfigurableProviders?: (entries: readonly LlmConfigurableProvider[]) => () => void })
    .registerConfigurableProviders
  if (typeof register !== 'function') return undefined
  try {
    return register.call(llm, [
      {
        provider: TRAEX_PROVIDER_ROUTE,
        displayName: 'TraeX Agent (local ACP)',
        settingsNs: name,
        settingsPath: [],
        declared: false,
        nativeAuth: { env: [], oauth: true },
      },
      {
        provider: AGY_PROVIDER_ROUTE,
        displayName: 'Antigravity Agent (local ACP)',
        settingsNs: name,
        settingsPath: [],
        declared: false,
        nativeAuth: { env: [], oauth: true },
      },
    ])
  } catch (error) {
    // Directory advertisement is advisory for settings surfaces; never block adapter startup.
    ctx.logger.debug(`${name}: skipped configurable provider registration (${error instanceof Error ? error.message : String(error)})`)
    return undefined
  }
}

function activeAcpRoutes(config: Readonly<TraexAcpProviderConfig>): AcpProviderRoute[] {
  const routes: AcpProviderRoute[] = []
  if (config.enabled) routes.push(TRAEX_PROVIDER_ROUTE)
  if (config.agyEnabled) routes.push(AGY_PROVIDER_ROUTE)
  return routes
}

export function apply(ctx: Context, input?: TraexAcpProviderConfig): void {
  let liveInput: TraexAcpProviderConfig | undefined = input
  let currentConfig = normalizeConfig(input)
  const disposeConfigurable = registerConfigurableRoutes(ctx, ctx.llm)

  const requestAttestor = createAgentLoopRequestAttestor(ctx.agents, ACP_PROVIDER_ROUTES, reference => ctx.llm.fileRequestText(reference))
  let adapter: TraexAcpAdapter | undefined
  let adapterRegistration: AdapterRegistrationHandle | (() => void) | undefined
  const capabilityDisposers = new Map<AcpProviderRoute, { readonly mode: ToolCallMode; readonly dispose: () => void }>()

  const ensureAdapter = (config: TraexAcpProviderConfig): TraexAcpAdapter => {
    if (adapter !== undefined) {
      adapter.updateConfig(config)
      return adapter
    }
    adapter = new TraexAcpAdapter(config, {
      // A local ACP subprocess must be bound to a live loop session, never a
      // prompt-selected or static workspace path.
      liveSessions: ctx.get('sessions') as LiveSessionLookup,
      requestAttestor,
      // Attachments are optional and may mount/unmount independently; resolve per operation.
      getAttachments: () => ctx.get('attachments') as AcpImageAttachmentReader | undefined,
      resolveTurnIsolationScope: sessionId => {
        const policy = ctx.get('assistantPolicy' as never, false) as
          | { resolveTurnIsolationScope?: TurnIsolationScopeProvider }
          | undefined
        return policy?.resolveTurnIsolationScope?.(sessionId)
      },
      resolveSandboxMode: sessionId => {
        const session = sessionId !== undefined
          ? (ctx.get('sessions') as { get?: (id: string) => unknown } | undefined)?.get?.(sessionId)
          : undefined
        return resolveInvocationSandboxMode(ctx, session)
      },
      onCatalogDiagnostic(diagnostic) {
        ctx.logger.warn(`${name}: ${diagnostic}`)
      },
      onDiagnostic(diagnostic) {
        if (currentConfig.logDiagnostics) {
          ctx.logger.warn(`${name} diagnostic: ${redactDiagnostic(diagnostic)}`)
        } else {
          ctx.logger.warn(`${name} wrote to stderr; content withheld (set logDiagnostics to inspect a redacted tail)`)
        }
      },
      onSettled(context) {
        const routeLabel = context.provider ?? TRAEX_PROVIDER_ROUTE
        // Credential-free lifecycle facts only; useful for diagnosing which phase a turn settled in.
        const detail = `phase=${context.phase} submission=${context.promptSubmissionState}`
          + ` textForwarded=${context.assistantTextForwarded}`
          + (context.teardownState !== undefined ? ` teardown=${context.teardownState}` : '')
          + (context.reasoningEffortFallback === true ? ' reasoningFallback=true' : '')
          + (context.terminalReason !== undefined ? ` terminal=${context.terminalReason}` : '')
          + (context.exitCode !== undefined ? ` exitCode=${String(context.exitCode)}` : '')
          + (context.signal !== undefined ? ` signal=${String(context.signal)}` : '')
          + (context.metrics !== undefined ? ` metrics=${JSON.stringify(context.metrics)}` : '')
          + (context.usage !== undefined ? ` usage=${JSON.stringify(context.usage)}` : '')
        if (context.outcome === 'ok') ctx.logger.debug(`${routeLabel} settled ok (${detail})`)
        else ctx.logger.info(`${routeLabel} settled ${context.outcome} (${detail})`)
      },
      onCatalogObserved(observation) {
        // Non-authoritative and diagnostic-only. ACP model ids are not length- or
        // control-char-bounded, so only the count is logged; raw ids are never emitted.
        ctx.logger.debug(`${name} observed ${observation.modelValues.length} model(s)`)
      },
    })
    return adapter
  }

  const syncCapabilities = (routes: readonly AcpProviderRoute[]): void => {
    const desired = new Set<AcpProviderRoute>(routes)
    for (const [route, entry] of capabilityDisposers.entries()) {
      if (!desired.has(route)) {
        capabilityDisposers.delete(route)
        entry.dispose()
      }
    }
    for (const route of routes) {
      const desiredMode: ToolCallMode = route === AGY_PROVIDER_ROUTE && currentConfig.agyNativeSession
        ? 'native'
        : 'bridge'
      const existing = capabilityDisposers.get(route)
      if (existing !== undefined && existing.mode === desiredMode) continue
      if (existing !== undefined) {
        capabilityDisposers.delete(route)
        existing.dispose()
      }
      capabilityDisposers.set(route, {
        mode: desiredMode,
        dispose: registerLlmRouteCapability(ctx.llm, {
          provider: route,
          toolCalls: desiredMode,
        }),
      })
    }
  }

  const reconcile = (nextInput: TraexAcpProviderConfig | undefined, logInitialDisabled = false): void => {
    const nextConfig = normalizeConfig(nextInput)
    const nextRoutes = activeAcpRoutes(nextConfig)
    const prevRoutes = activeAcpRoutes(currentConfig)
    currentConfig = nextConfig
    if (adapter !== undefined) adapter.updateConfig(nextConfig)
    if (nextRoutes.length === 0) {
      if (adapterRegistration !== undefined) {
        if (typeof (adapterRegistration as AdapterRegistrationHandle).replace === 'function') {
          (adapterRegistration as AdapterRegistrationHandle).replace([])
        } else {
          adapterRegistration()
          adapterRegistration = undefined
        }
      }
      syncCapabilities([])
      if (logInitialDisabled) {
        ctx.logger.warn('dsh-ray-traex-acp-provider: disabled until config.enabled or config.agyEnabled is true')
      }
      return
    }

    const activeAdapter = ensureAdapter(nextConfig)
    syncCapabilities(nextRoutes)
    if (adapterRegistration === undefined) {
      adapterRegistration = ctx.llm.registerAdapter(nextRoutes, activeAdapter)
    } else if (typeof (adapterRegistration as AdapterRegistrationHandle).replace === 'function') {
      (adapterRegistration as AdapterRegistrationHandle).replace(nextRoutes)
    } else if (prevRoutes.join(',') !== nextRoutes.join(',')) {
      adapterRegistration()
      adapterRegistration = ctx.llm.registerAdapter(nextRoutes, activeAdapter)
    }
    if (logInitialDisabled || prevRoutes.join(',') !== nextRoutes.join(',')) {
      ctx.logger.info(`Local ACP providers registered: ${nextRoutes.join(', ')}`)
    }
  }

  const disposeAll = (): void => {
    for (const entry of [...capabilityDisposers.values()].reverse()) entry.dispose()
    capabilityDisposers.clear()
    if (typeof adapterRegistration === 'function') adapterRegistration()
    adapterRegistration = undefined
    disposeConfigurable?.()
    adapter?.shutdown()
  }

  try {
    reconcile(input, true)
  } catch (error) {
    disposeAll()
    throw error
  }

  ctx.effect(() => disposeAll, 'dsh-ray-traex-acp-provider.processes')
  if (typeof ctx.on === 'function') {
    ctx.on('loader/volatile-update' as never, () => {
      try {
        reconcile(liveInput, false)
      } catch (error) {
        ctx.logger.warn(`${name}: volatile update skipped (${error instanceof Error ? error.message : String(error)})`)
      }
    })
    ctx.on('internal/update', (nextConfig, next) => {
      let normalizedNext: TraexAcpProviderConfig
      try {
        normalizedNext = normalizeConfig(nextConfig)
      } catch {
        return next()
      }
      if (!hasOnlyVolatileConfigChanges(currentConfig, normalizedNext)) {
        return next()
      }
      liveInput = nextConfig
      reconcile(nextConfig, false)
      return undefined
    })
  }
}
