import type { TaintSourceKind } from './trust-taint.js'

export interface TurnIsolationScope {
  readonly sessionId?: string
  readonly tainted: boolean
  /** Bound single workspace when tainted (or worker ticket bound workspace); undefined if untainted. */
  readonly boundWorkspace?: string
  /** Frozen snapshot of writable roots for worker sessions (captured at dispatchTicket); follow-ups inherit without expansion. */
  readonly frozenWritableRoots?: readonly string[]
  /** Optional turn key for monotonic intra-turn taint latch. */
  readonly turnKey?: string
  /** Active taint sources currently present in the effective context. */
  readonly taintSources?: readonly TaintSourceKind[]
  /** Surviving session surface seqs that currently carry active taint. */
  readonly taintSeqs?: readonly number[]
}

export type TurnIsolationScopeProvider = (sessionId: string | undefined) => TurnIsolationScope | undefined

export interface ResolvedHostWritableScope {
  readonly sessionId?: string
  readonly tainted: boolean
  readonly workerFrozen: boolean
  readonly boundWorkspace?: string
  readonly registeredWorkspaces: readonly string[]
  readonly defaultWorkspace?: string
  readonly extraWritableRoots: readonly string[]
  readonly rayHomeWritableSubtrees: readonly string[]
  readonly sandboxTmpDir: string
  readonly sandboxCacheRoot: string
  readonly writableRoots: readonly string[]
}
