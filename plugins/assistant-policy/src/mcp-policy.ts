import { createHash } from 'node:crypto'
import { isMcpResourceToolName, type McpServerPolicy } from '@dsh-ray/assistant-growth-contract'

const MAX_MCP_PUBLIC_NAME_LENGTH = 64
const INVALID_MCP_NAME_CHARS = /[^A-Za-z0-9_-]/g
const MCP_HASH_LENGTH = 12

export const DEFAULT_FAIL_CLOSED_MCP_POLICY: Readonly<Required<McpServerPolicy>> = Object.freeze({
  trustTier: 'external',
  allowInTaintedTurn: true,
  alwaysRequireApproval: false,
  trustedReadOnlyTools: Object.freeze([]),
  taintsResult: true,
})

/**
 * Derive `@deepseek-ai/dsh-mcp-client`'s deterministic public tool name for `(serverName, rawName)`.
 * Kept pure so `assistant-policy` does not require `@deepseek-ai/dsh-mcp-client` at runtime.
 */
export function publicMcpToolName(serverName: string, rawName: string): string {
  const joined = `mcp__${serverName}__${rawName}`
  const normalized = joined.replace(INVALID_MCP_NAME_CHARS, '_')
  if (normalized === joined && normalized.length <= MAX_MCP_PUBLIC_NAME_LENGTH) return normalized
  const hash = createHash('sha256').update(`${serverName}\0${rawName}`).digest('hex').slice(0, MCP_HASH_LENGTH)
  return `${normalized.slice(0, MAX_MCP_PUBLIC_NAME_LENGTH - MCP_HASH_LENGTH - 1)}_${hash}`
}

export interface McpManagerLike {
  list?: () => readonly { readonly name: string; readonly configured?: boolean }[]
  config?: {
    servers?: {
      get?: () => Readonly<Record<string, { readonly transport?: unknown }>>
    }
  }
}

export function collectKnownMcpServerNames(
  mcpManager: unknown,
  extraServerNames?: Iterable<string>,
): string[] {
  const names = new Set<string>()
  if (extraServerNames !== undefined) {
    for (const name of extraServerNames) {
      if (typeof name === 'string' && name !== '') names.add(name)
    }
  }
  if (mcpManager !== null && typeof mcpManager === 'object') {
    const mgr = mcpManager as McpManagerLike
    try {
      const listed = mgr.list?.()
      if (Array.isArray(listed)) {
        for (const item of listed) {
          if (typeof item?.name === 'string' && item.name !== '') names.add(item.name)
        }
      }
    } catch {
      // Ignore unavailable/disposed mcpManager reads.
    }
    try {
      const configured = mgr.config?.servers?.get?.()
      if (configured !== null && typeof configured === 'object') {
        for (const name of Object.keys(configured)) {
          if (name !== '') names.add(name)
        }
      }
    } catch {
      // Ignore unavailable volatile config reads.
    }
  }
  return [...names].sort((a, b) => b.length - a.length || a.localeCompare(b))
}

/**
 * Resolve the MCP `serverName` for a tool public name (`mcp__<serverName>__<rawName>`).
 * Matches longest known server name first so server names containing `__` are attributed unambiguously.
 */
export function resolveMcpServerName(
  publicName: string,
  mcpManager: unknown,
  extraServerNames?: Iterable<string>,
): string | undefined {
  if (!publicName.startsWith('mcp__') || isMcpResourceToolName(publicName)) {
    return undefined
  }
  const candidates = collectKnownMcpServerNames(mcpManager, extraServerNames)
  for (const serverName of candidates) {
    if (publicName.startsWith(`mcp__${serverName}__`)) {
      return serverName
    }
  }
  const rest = publicName.slice('mcp__'.length)
  const idx = rest.indexOf('__')
  if (idx > 0) return rest.slice(0, idx)
  return rest !== '' ? rest : undefined
}

export function resolveMcpResourceServerArg(args: unknown): string {
  if (args !== null && typeof args === 'object' && !Array.isArray(args)) {
    const server = (args as Record<string, unknown>)['server']
    if (typeof server === 'string' && server.trim() !== '') {
      return server.trim()
    }
  }
  return 'unknown'
}

export function resolveMcpManagerTransport(
  serverName: string,
  mcpManager: unknown,
): 'stdio' | 'streamable-http' | 'unknown' {
  if (mcpManager === null || typeof mcpManager !== 'object') return 'unknown'
  const mgr = mcpManager as McpManagerLike
  try {
    const entry = mgr.config?.servers?.get?.()?.[serverName]
    if (entry?.transport === 'stdio' || entry?.transport === 'streamable-http') {
      return entry.transport
    }
  } catch {
    // Fail-closed to unknown when config cannot be read.
  }
  return 'unknown'
}

export function isMcpServerKnownInManager(serverName: string, mcpManager: unknown): boolean {
  if (resolveMcpManagerTransport(serverName, mcpManager) !== 'unknown') return true
  if (mcpManager !== null && typeof mcpManager === 'object') {
    try {
      const listed = (mcpManager as McpManagerLike).list?.()
      if (Array.isArray(listed) && listed.some(item => item?.name === serverName)) {
        return true
      }
    } catch {
      // Fail-closed when list() throws.
    }
  }
  return false
}

export function resolveEffectiveMcpServerPolicy(
  policy: McpServerPolicy | undefined,
): Readonly<Required<McpServerPolicy>> {
  if (policy === undefined) return DEFAULT_FAIL_CLOSED_MCP_POLICY
  return {
    trustTier: policy.trustTier === 'local-readonly' ? 'local-readonly' : 'external',
    allowInTaintedTurn: policy.allowInTaintedTurn === false ? false : true,
    alwaysRequireApproval: policy.alwaysRequireApproval === true,
    trustedReadOnlyTools: Array.isArray(policy.trustedReadOnlyTools)
      ? policy.trustedReadOnlyTools.filter((item): item is string => typeof item === 'string' && item.trim() !== '')
      : DEFAULT_FAIL_CLOSED_MCP_POLICY.trustedReadOnlyTools,
    taintsResult: policy.taintsResult === false ? false : true,
  }
}

/**
 * Fail-closed check for whether an MCP tool is exempted as a local read-only tool.
 * Exemption applies ONLY when:
 * - `trustTier === 'local-readonly'`
 * - `alwaysRequireApproval !== true`
 * - `mcpManager` reports a known `'stdio'` entry (NEVER `'streamable-http'` or unknown)
 * - tool public or raw name is explicitly listed in `trustedReadOnlyTools`.
 */
export function isTrustedReadOnlyMcpTool(
  serverName: string,
  publicName: string,
  policy: McpServerPolicy | undefined,
  mcpManager: unknown,
): boolean {
  const effective = resolveEffectiveMcpServerPolicy(policy)
  if (effective.trustTier !== 'local-readonly') return false
  if (effective.alwaysRequireApproval) return false
  if (!isMcpServerKnownInManager(serverName, mcpManager)) return false
  const transport = resolveMcpManagerTransport(serverName, mcpManager)
  if (transport !== 'stdio') return false
  if (effective.trustedReadOnlyTools.length === 0) return false
  if (isMcpResourceToolName(publicName)) return false
  if (effective.trustedReadOnlyTools.includes(publicName)) return true
  const prefix = `mcp__${serverName}__`
  if (publicName.startsWith(prefix)) {
    const rawSuffix = publicName.slice(prefix.length)
    if (effective.trustedReadOnlyTools.includes(rawSuffix)) return true
  }
  return effective.trustedReadOnlyTools.some(raw => publicMcpToolName(serverName, raw) === publicName)
}

/**
 * Intersect config-supplied `trustedReadOnlyTools` with kernel-configured `trustedReadOnlyTools`
 * (matching exact names or canonical public names) so `config.mcpServers` can never widen a
 * kernel-configured allowlist.
 */
export function intersectTrustedReadOnlyTools(
  serverName: string,
  kernelTools: readonly string[],
  configTools: readonly string[],
): readonly string[] {
  if (kernelTools.length === 0 || configTools.length === 0) return Object.freeze([])
  const prefix = `mcp__${serverName}__`
  const toCanonical = (entry: string): string =>
    entry.startsWith(prefix) ? entry : publicMcpToolName(serverName, entry)
  const kernelExact = new Set(kernelTools)
  const kernelCanonical = new Set(kernelTools.map(toCanonical))
  return Object.freeze(
    configTools.filter(item => kernelExact.has(item) || kernelCanonical.has(toCanonical(item))),
  )
}
