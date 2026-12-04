import type { Session } from '@deepseek-ai/dsh-session'
import type { TaintSourceKind, TurnIsolationScope } from '@dsh-ray/assistant-growth-contract'

export interface SurfaceTaintRecord {
  readonly seq: number
  readonly source: TaintSourceKind
  readonly clearsOnShadowByRayEpisodic: boolean
  readonly acquiredAt: number
}

export interface SessionTaintState {
  readonly sessionId: string
  turnKey?: string
  boundWorkspace?: string
  frozenWritableRoots?: readonly string[]
  readonly activeSurfaceTaints: Map<number, SurfaceTaintRecord>
  readonly activeRuntimeContextTaints: Set<TaintSourceKind>
  readonly carriedCompactionTaint: Set<TaintSourceKind>
  readonly inheritedTaint: Set<TaintSourceKind>
  readonly pendingCallTaints: Map<string, TaintSourceKind>
  readonly observedToolCalls: Map<string, { readonly name: string; readonly arguments: unknown }>
  taintedInCurrentTurn: boolean
  hydratedFromEvents: boolean
}

export interface SessionTaintSnapshot {
  readonly sessionId: string
  readonly tainted: boolean
  readonly taintSources: readonly TaintSourceKind[]
  readonly taintSeqs: readonly number[]
  readonly boundWorkspace?: string
  readonly frozenWritableRoots?: readonly string[]
  readonly turnKey?: string
}

const VALID_TAINT_SOURCES: ReadonlySet<string> = new Set<TaintSourceKind>([
  'web-fetch',
  'web-search',
  'web-learning',
  'peer-bot',
  'forwarded-message',
  'quoted-external',
  'event-trigger',
  'taught-memory',
  'worker-tainted',
  'untrusted-tool',
  'recalled-episode',
])

export function isTaintSourceKind(value: unknown): value is TaintSourceKind {
  return typeof value === 'string' && VALID_TAINT_SOURCES.has(value)
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return undefined
  return value as Record<string, unknown>
}

export function classifyToolCallTaintSource(
  toolName: string,
  args: unknown,
): TaintSourceKind | undefined {
  if (toolName === 'web_fetch' || toolName === 'web_fetch_readonly') return 'web-fetch'
  if (toolName === 'web_search') return 'web-search'
  if (toolName === 'action_github_inspect' || toolName === 'action_http_request') return 'untrusted-tool'
  if (toolName === 'action_lark_action') {
    const rec = asRecord(args)
    if (rec?.operation === 'lark.read-messages') return 'untrusted-tool'
  }
  return undefined
}

function classifyUserMessageTaintSource(
  source: Record<string, unknown> | undefined,
): TaintSourceKind | undefined {
  if (source === undefined) return undefined
  const kind = typeof source.kind === 'string' ? source.kind : ''
  if (kind === 'compaction' || kind === 'runtime-context' || kind === 'ray-status-meter') {
    return undefined
  }
  if (kind === 'ray-episodic') {
    if (source.tainted !== true && source.taintSource === undefined) {
      return undefined
    }
    if (isTaintSourceKind(source.taintSource)) return source.taintSource
    return source.tainted === true ? 'recalled-episode' : undefined
  }
  if (kind === 'ray-worker') {
    if (source.tainted !== true && source.taintSource === undefined) {
      return undefined
    }
    if (isTaintSourceKind(source.taintSource)) return source.taintSource
    return source.tainted === true ? 'worker-tainted' : undefined
  }
  if (kind === 'event-triggers') return 'event-trigger'
  if (kind === 'ray-worker-handback') {
    if (source.tainted === true || source.trustTier === 'untrusted-external') return 'worker-tainted'
    return undefined
  }
  if (isTaintSourceKind(source.taintSource)) return source.taintSource
  if (source.tainted === true || source.trustTier === 'untrusted-external') {
    if (kind === 'assistant-automations') return 'event-trigger'
    if (kind === 'delivery') return 'forwarded-message'
    return 'untrusted-tool'
  }
  return undefined
}

export class SessionTaintLedger {
  private readonly states = new Map<string, SessionTaintState>()
  private readonly sessions = new Map<string, Session>()
  private readonly now: () => number

  constructor(now: () => number = Date.now) {
    this.now = now
  }

  private getOrCreateState(sessionId: string): SessionTaintState {
    let state = this.states.get(sessionId)
    if (state === undefined) {
      state = {
        sessionId,
        activeSurfaceTaints: new Map(),
        activeRuntimeContextTaints: new Set(),
        carriedCompactionTaint: new Set(),
        inheritedTaint: new Set(),
        pendingCallTaints: new Map(),
        observedToolCalls: new Map(),
        taintedInCurrentTurn: false,
        hydratedFromEvents: false,
      }
      this.states.set(sessionId, state)
    }
    return state
  }

  registerSession(session: Session): void {
    const sessionId = String(session.id)
    this.sessions.set(sessionId, session)
    const state = this.getOrCreateState(sessionId)
    const cwd = session.header?.cwd
    if (typeof cwd === 'string' && cwd.trim() !== '' && state.boundWorkspace === undefined) {
      state.boundWorkspace = cwd
    }
    if (!state.hydratedFromEvents) {
      state.hydratedFromEvents = true
      for (const event of session.snapshotEvents()) {
        this.applySessionEvent(session, state, event as unknown as Record<string, unknown>)
      }
    }
  }

  onSessionEvent(session: Session, event: unknown): void {
    const sessionId = String(session.id)
    this.sessions.set(sessionId, session)
    const state = this.getOrCreateState(sessionId)
    const cwd = session.header?.cwd
    if (typeof cwd === 'string' && cwd.trim() !== '' && state.boundWorkspace === undefined) {
      state.boundWorkspace = cwd
    }
    if (!state.hydratedFromEvents) {
      // Snapshot already includes the emitted event if called synchronously after append.
      state.hydratedFromEvents = true
      const events = session.snapshotEvents()
      const emittedSeq = asRecord(event)?.seq
      let sawEmitted = false
      for (const existing of events) {
        if (emittedSeq !== undefined && Number(existing.seq) === Number(emittedSeq)) {
          sawEmitted = true
        }
        this.applySessionEvent(session, state, existing as unknown as Record<string, unknown>)
      }
      if (!sawEmitted && event !== undefined) {
        this.applySessionEvent(session, state, asRecord(event))
      }
      return
    }
    this.applySessionEvent(session, state, asRecord(event))
  }

  private applySessionEvent(
    session: Session,
    state: SessionTaintState,
    event: Record<string, unknown> | undefined,
  ): void {
    if (event === undefined) return
    const type = typeof event.type === 'string' ? event.type : ''
    const data = asRecord(event.data)
    const seq = typeof event.seq === 'number' && Number.isSafeInteger(event.seq) ? event.seq : undefined

    if (type === 'turn/start') {
      const turn = data?.turn
      if (typeof turn === 'number' || typeof turn === 'string') {
        state.turnKey = `turn-${String(turn)}`
      }
      return
    }

    if (type === 'turn/end') {
      // Taint NEVER clears on mere turn/end. Only clear intra-turn lock if untainted.
      if (!this.isStateTainted(state)) {
        state.taintedInCurrentTurn = false
      }
      return
    }

    if (type === 'tool/call') {
      const callId = typeof data?.callId === 'string' ? data.callId : undefined
      const name = typeof data?.name === 'string' ? data.name : undefined
      if (callId !== undefined && name !== undefined) {
        state.observedToolCalls.set(callId, { name, arguments: data?.arguments })
        const autoSource = classifyToolCallTaintSource(name, data?.arguments)
        if (autoSource !== undefined && !state.pendingCallTaints.has(callId)) {
          state.pendingCallTaints.set(callId, autoSource)
        }
      }
      return
    }

    if (type !== 'user/message' && type !== 'tool/result') {
      return
    }

    const surfaceOp = event.surfaceOp
    const isReplaceOp = asRecord(surfaceOp)?.op === 'replace'
    const startSeq = isReplaceOp ? Number(asRecord(surfaceOp)?.startSeq) : undefined
    const endSeq = isReplaceOp ? Number(asRecord(surfaceOp)?.endSeq) : undefined
    const sourceEventSeqs = Array.isArray(event.sourceEventSeqs)
      ? new Set(event.sourceEventSeqs.map(v => Number(v)).filter(Number.isSafeInteger))
      : undefined

    const message = type === 'user/message' ? data : asRecord(data?.message)
    const messageSource = asRecord(message?.source)
    const messageSourceKind = typeof messageSource?.kind === 'string' ? messageSource.kind : ''

    if (isReplaceOp && seq !== undefined) {
      const shadowedRecords: SurfaceTaintRecord[] = []
      for (const [trackedSeq, record] of state.activeSurfaceTaints.entries()) {
        const inRange = startSeq !== undefined && endSeq !== undefined
          && Number.isSafeInteger(startSeq) && Number.isSafeInteger(endSeq)
          && trackedSeq >= startSeq && trackedSeq <= endSeq
        const inSourceSeqs = sourceEventSeqs?.has(trackedSeq) === true
        if (inRange || inSourceSeqs) {
          shadowedRecords.push(record)
          state.activeSurfaceTaints.delete(trackedSeq)
        }
      }

      if (shadowedRecords.length > 0) {
        if (type === 'tool/result') {
          // ToolResultPruner leaves truncated head/tail slices on the surface -> preserve taint on replacement seq.
          const primary = shadowedRecords[0]!
          state.activeSurfaceTaints.set(seq, {
            seq,
            source: primary.source,
            clearsOnShadowByRayEpisodic: true,
            acquiredAt: primary.acquiredAt,
          })
          state.taintedInCurrentTurn = true
        } else if (type === 'user/message' && messageSourceKind === 'compaction') {
          // LLM-generated compaction summary may embed prompt-injection influence from tainted span.
          for (const rec of shadowedRecords) {
            state.carriedCompactionTaint.add(rec.source)
          }
          state.taintedInCurrentTurn = true
        } else if (type === 'user/message' && messageSourceKind === 'ray-episodic') {
          // RayEpisodicRuntime static non-LLM pointer carries zero raw text/tool output -> clean removal!
        }
      }
      // Also synchronize against live surface.nodes if available, without deleting freshly added seq.
      const surfaceNodes = session.surface?.nodes
      if (Array.isArray(surfaceNodes) && messageSourceKind === 'ray-episodic') {
        const activeSet = new Set(surfaceNodes.map(n => Number(n)))
        for (const trackedSeq of Array.from(state.activeSurfaceTaints.keys())) {
          if (!activeSet.has(trackedSeq)) {
            state.activeSurfaceTaints.delete(trackedSeq)
          }
        }
      }
    }

    if (seq === undefined) return

    if (type === 'user/message') {
      const taintSource = classifyUserMessageTaintSource(messageSource)
      if (taintSource !== undefined) {
        state.activeSurfaceTaints.set(seq, {
          seq,
          source: taintSource,
          clearsOnShadowByRayEpisodic: true,
          acquiredAt: this.now(),
        })
        state.taintedInCurrentTurn = true
      }
      return
    }

    if (type === 'tool/result') {
      const callId = typeof data?.callId === 'string'
        ? data.callId
        : typeof messageSource?.callId === 'string'
          ? messageSource.callId
          : undefined
      let source: TaintSourceKind | undefined
      if (callId !== undefined) {
        source = state.pendingCallTaints.get(callId)
        if (source === undefined) {
          const observed = state.observedToolCalls.get(callId)
          if (observed !== undefined) {
            source = classifyToolCallTaintSource(observed.name, observed.arguments)
          }
        }
      }
      if (source === undefined && typeof data?.name === 'string') {
        source = classifyToolCallTaintSource(data.name, undefined)
      }
      if (source !== undefined) {
        if (callId !== undefined) {
          state.pendingCallTaints.delete(callId)
        }
        state.activeSurfaceTaints.set(seq, {
          seq,
          source,
          clearsOnShadowByRayEpisodic: true,
          acquiredAt: this.now(),
        })
        state.taintedInCurrentTurn = true
      }
    }
  }

  observeToolExecution(
    sessionId: string,
    callId: string,
    toolName: string,
    args: unknown,
    extraSource?: TaintSourceKind,
  ): void {
    const state = this.getOrCreateState(sessionId)
    state.observedToolCalls.set(callId, { name: toolName, arguments: args })
    const source = extraSource ?? classifyToolCallTaintSource(toolName, args)
    if (source !== undefined) {
      state.pendingCallTaints.set(callId, source)
    }
  }

  markCallTaint(sessionId: string, callId: string, source: TaintSourceKind): void {
    const state = this.getOrCreateState(sessionId)
    state.pendingCallTaints.set(callId, source)
    const session = this.sessions.get(sessionId)
    if (session !== undefined) {
      // If tool/result was already appended, attach directly to its surface seq.
      for (const ev of session.snapshotEvents()) {
        if (ev.type === 'tool/result') {
          const msgSource = asRecord(asRecord(ev.data)?.message)?.source
          if (asRecord(msgSource)?.callId === callId && session.surface.nodes.includes(ev.seq)) {
            state.pendingCallTaints.delete(callId)
            state.activeSurfaceTaints.set(Number(ev.seq), {
              seq: Number(ev.seq),
              source,
              clearsOnShadowByRayEpisodic: true,
              acquiredAt: this.now(),
            })
            state.taintedInCurrentTurn = true
          }
        }
      }
    }
  }

  markSessionTaint(
    sessionId: string,
    input: { readonly source: TaintSourceKind; readonly seq?: number; readonly callId?: string; readonly inherited?: boolean },
  ): void {
    const state = this.getOrCreateState(sessionId)
    if (input.callId !== undefined) {
      this.markCallTaint(sessionId, input.callId, input.source)
    }
    if (input.seq !== undefined && Number.isSafeInteger(input.seq)) {
      state.activeSurfaceTaints.set(input.seq, {
        seq: input.seq,
        source: input.source,
        clearsOnShadowByRayEpisodic: true,
        acquiredAt: this.now(),
      })
    } else if (input.inherited !== false && input.callId === undefined) {
      state.inheritedTaint.add(input.source)
    }
    state.taintedInCurrentTurn = true
  }

  setRuntimeContextTaint(sessionId: string, source: TaintSourceKind, active: boolean): void {
    const state = this.getOrCreateState(sessionId)
    if (active) {
      state.activeRuntimeContextTaints.add(source)
      state.taintedInCurrentTurn = true
    } else {
      state.activeRuntimeContextTaints.delete(source)
    }
  }

  setSessionIsolationBinding(
    sessionId: string,
    binding: { readonly boundWorkspace?: string; readonly frozenWritableRoots?: readonly string[] },
  ): void {
    const state = this.getOrCreateState(sessionId)
    if (binding.boundWorkspace !== undefined && (!state.taintedInCurrentTurn || state.boundWorkspace === undefined)) {
      state.boundWorkspace = binding.boundWorkspace
    }
    if (binding.frozenWritableRoots !== undefined && state.frozenWritableRoots === undefined) {
      state.frozenWritableRoots = Object.freeze([...binding.frozenWritableRoots])
    }
  }

  private isStateTainted(state: SessionTaintState): boolean {
    return state.activeSurfaceTaints.size > 0
      || state.activeRuntimeContextTaints.size > 0
      || state.carriedCompactionTaint.size > 0
      || state.inheritedTaint.size > 0
  }

  getSnapshot(sessionId: string): SessionTaintSnapshot {
    const session = this.sessions.get(sessionId)
    if (session !== undefined) {
      const state = this.getOrCreateState(sessionId)
      if (!state.hydratedFromEvents) {
        this.registerSession(session)
      }
    }
    const state = this.states.get(sessionId)
    if (state === undefined) {
      return {
        sessionId,
        tainted: false,
        taintSources: [],
        taintSeqs: [],
      }
    }
    const sources = new Set<TaintSourceKind>()
    for (const rec of state.activeSurfaceTaints.values()) sources.add(rec.source)
    for (const src of state.activeRuntimeContextTaints) sources.add(src)
    for (const src of state.carriedCompactionTaint) sources.add(src)
    for (const src of state.inheritedTaint) sources.add(src)
    const seqs = [...state.activeSurfaceTaints.keys()].sort((a, b) => a - b)
    const tainted = sources.size > 0
    return {
      sessionId,
      tainted,
      taintSources: Object.freeze([...sources]),
      taintSeqs: Object.freeze(seqs),
      ...(state.boundWorkspace !== undefined ? { boundWorkspace: state.boundWorkspace } : {}),
      ...(state.frozenWritableRoots !== undefined ? { frozenWritableRoots: state.frozenWritableRoots } : {}),
      ...(state.turnKey !== undefined ? { turnKey: state.turnKey } : {}),
    }
  }

  resolveScope(sessionId: string | undefined): TurnIsolationScope | undefined {
    if (sessionId === undefined || sessionId === '') return undefined
    const snap = this.getSnapshot(sessionId)
    const hasState = snap.tainted || snap.boundWorkspace !== undefined || snap.frozenWritableRoots !== undefined
    if (!hasState) return undefined
    return {
      sessionId,
      tainted: snap.tainted,
      ...(snap.tainted && snap.boundWorkspace !== undefined ? { boundWorkspace: snap.boundWorkspace } : {}),
      ...(snap.frozenWritableRoots !== undefined ? { frozenWritableRoots: snap.frozenWritableRoots } : {}),
      ...(snap.turnKey !== undefined ? { turnKey: snap.turnKey } : {}),
      ...(snap.tainted ? { taintSources: snap.taintSources, taintSeqs: snap.taintSeqs } : {}),
    }
  }
}
