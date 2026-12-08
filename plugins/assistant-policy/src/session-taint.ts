import type { Session } from '@deepseek-ai/dsh-session'
import { isMcpToolName, type TaintSourceKind, type TurnIsolationScope } from '@dsh-ray/assistant-growth-contract'

export interface SurfaceTaintRecord {
  readonly seq: number
  readonly source: TaintSourceKind
  readonly clearsOnShadowByRayEpisodic: boolean
  readonly acquiredAt: number
}

export interface CallDispositionEntry {
  status: 'observed' | 'dispatched' | 'blocked'
  name?: string
  arguments?: unknown
  taintSource?: TaintSourceKind
  toolCallSeq?: number
  fromToolCallEvent?: boolean
  fromObserve?: boolean
  watermarkSeq: number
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
  readonly callDispositions: Map<string, CallDispositionEntry[]>
  readonly pendingCallTaints: Map<string, TaintSourceKind>
  readonly observedToolCalls: Map<string, { readonly name: string; readonly arguments: unknown }>
  readonly dispatchedResultSeqs: Set<number>
  readonly blockedResultSeqs: Set<number>
  readonly priorResultSeqs: Set<number>
  taintedInCurrentTurn: boolean
  turnClosed: boolean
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

function extractToolResultCallId(data: Record<string, unknown> | undefined): string | undefined {
  if (typeof data?.callId === 'string') return data.callId
  const msgSourceCallId = asRecord(asRecord(data?.message)?.source)?.callId
  return typeof msgSourceCallId === 'string' ? msgSourceCallId : undefined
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
  if (isMcpToolName(toolName)) return 'untrusted-tool'
  return undefined
}

function classifyUserMessageTaintSource(
  source: Record<string, unknown> | undefined,
): TaintSourceKind | undefined {
  if (source === undefined) return undefined
  const kind = typeof source.kind === 'string' ? source.kind : ''
  if (kind === 'runtime-context' || kind === 'ray-status-meter' || kind === 'taught-memory') {
    return undefined
  }
  if (kind === 'compaction') {
    if (source.tainted !== true && source.trustTier !== 'untrusted-external') {
      return undefined
    }
    if (isTaintSourceKind(source.taintSource) && source.taintSource !== 'taught-memory') {
      return source.taintSource
    }
    return 'untrusted-tool'
  }
  if (kind === 'ray-episodic' || kind === 'recalled-episode') {
    if (source.tainted !== true && source.trustTier !== 'untrusted-external') {
      return undefined
    }
    if (isTaintSourceKind(source.taintSource) && source.taintSource !== 'taught-memory') {
      return source.taintSource
    }
    return 'recalled-episode'
  }
  if (kind === 'ray-worker') {
    if (source.tainted !== true && source.taintSource === undefined) {
      return undefined
    }
    if (isTaintSourceKind(source.taintSource) && source.taintSource !== 'taught-memory') return source.taintSource
    return source.tainted === true ? 'worker-tainted' : undefined
  }
  if (kind === 'event-triggers') return 'event-trigger'
  if (kind === 'ray-worker-handback') {
    if (source.tainted === true || source.trustTier === 'untrusted-external') return 'worker-tainted'
    return undefined
  }
  if (source.taintSource === 'taught-memory') return undefined
  if (source.taintSource === 'recalled-episode' && source.tainted !== true && source.trustTier !== 'untrusted-external') {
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
  private readonly toolCallClassifier: (toolName: string, args: unknown) => TaintSourceKind | undefined

  constructor(
    now: () => number = Date.now,
    toolCallClassifier: (toolName: string, args: unknown) => TaintSourceKind | undefined = classifyToolCallTaintSource,
  ) {
    this.now = now
    this.toolCallClassifier = toolCallClassifier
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
        callDispositions: new Map(),
        pendingCallTaints: new Map(),
        observedToolCalls: new Map(),
        dispatchedResultSeqs: new Set(),
        blockedResultSeqs: new Set(),
        priorResultSeqs: new Set(),
        taintedInCurrentTurn: false,
        turnClosed: false,
        hydratedFromEvents: false,
      }
      this.states.set(sessionId, state)
    }
    return state
  }

  private latestSessionSeq(session: Session | undefined): number {
    if (session === undefined) return 0
    const events = session.snapshotEvents()
    const last = events[events.length - 1]
    return typeof last?.seq === 'number' && Number.isSafeInteger(last.seq) ? last.seq : 0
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
      const nextTurnKey = (typeof turn === 'number' || typeof turn === 'string')
        ? `turn-${String(turn)}`
        : undefined
      const isNewTurnAfterPrevious = state.turnClosed
        || (state.turnKey !== undefined && nextTurnKey !== undefined && state.turnKey !== nextTurnKey)
      if (isNewTurnAfterPrevious) {
        state.activeSurfaceTaints.clear()
        state.carriedCompactionTaint.clear()
        state.taintedInCurrentTurn = false
      }
      state.turnClosed = false
      if (nextTurnKey !== undefined) {
        state.turnKey = nextTurnKey
      }
      return
    }

    if (type === 'turn/end') {
      // Scope intra-turn taint lock to the active turn so subsequent clean turns start clean.
      state.taintedInCurrentTurn = false
      state.turnClosed = true
      return
    }

    if (type === 'tool/call') {
      const callId = typeof data?.callId === 'string' ? data.callId : undefined
      const name = typeof data?.name === 'string' ? data.name : undefined
      if (callId !== undefined && name !== undefined) {
        const autoSource = this.toolCallClassifier(name, data?.arguments)
        const queue = state.callDispositions.get(callId) ?? []
        queue.push({
          status: 'observed',
          name,
          arguments: data?.arguments,
          ...(autoSource !== undefined ? { taintSource: autoSource } : {}),
          ...(seq !== undefined ? { toolCallSeq: seq } : {}),
          fromToolCallEvent: true,
          watermarkSeq: seq ?? this.latestSessionSeq(session),
        })
        state.callDispositions.set(callId, queue)
        state.observedToolCalls.set(callId, { name, arguments: data?.arguments })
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
          if (shadowedRecords.some(rec => state.dispatchedResultSeqs.has(rec.seq))) {
            state.dispatchedResultSeqs.add(seq)
          }
          state.activeSurfaceTaints.set(seq, {
            seq,
            source: primary.source,
            clearsOnShadowByRayEpisodic: true,
            acquiredAt: primary.acquiredAt,
          })
          state.taintedInCurrentTurn = true
        } else if (type === 'user/message' && messageSourceKind === 'compaction') {
          // Local compaction summary only carries taint forward when explicitly marked tainted/untrusted.
          if (messageSource?.tainted === true || messageSource?.trustTier === 'untrusted-external') {
            for (const rec of shadowedRecords) {
              state.carriedCompactionTaint.add(rec.source)
            }
            state.taintedInCurrentTurn = true
          }
        } else if (type === 'user/message' && messageSourceKind === 'ray-episodic') {
          // RayEpisodicRuntime static non-LLM pointer carries zero raw text/tool output -> clean removal!
        }
      }
      // Also synchronize against live surface.nodes if available, without deleting freshly added seq.
      const surfaceNodes = session.surface?.nodes
      if (Array.isArray(surfaceNodes) && (messageSourceKind === 'ray-episodic' || messageSourceKind === 'compaction')) {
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
      if (
        state.turnClosed
        && !isReplaceOp
        && messageSourceKind !== 'ray-episodic'
        && messageSourceKind !== 'compaction'
      ) {
        state.activeSurfaceTaints.clear()
        state.carriedCompactionTaint.clear()
        state.taintedInCurrentTurn = false
        state.turnClosed = false
      }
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
      if (isReplaceOp) return
      const callId = extractToolResultCallId(data)
      let matchedEntry: CallDispositionEntry | undefined
      let isBlockedOnly = false

      if (callId !== undefined) {
        const queue = state.callDispositions.get(callId)
        if (queue !== undefined && queue.length > 0) {
          if (sourceEventSeqs !== undefined) {
            const idx = queue.findIndex(entry => entry.toolCallSeq !== undefined && sourceEventSeqs.has(entry.toolCallSeq))
            if (idx >= 0) {
              matchedEntry = queue.splice(idx, 1)[0]
              const hasOverlappingDispatched = queue.some(entry => entry.status === 'dispatched')
              if (matchedEntry?.status === 'blocked') {
                if (!hasOverlappingDispatched) {
                  isBlockedOnly = true
                } else {
                  const activeDispatched = queue.find(entry => entry.status === 'dispatched')
                  const resolvedName = activeDispatched?.name ?? matchedEntry.name
                  const resolvedArgs = activeDispatched?.arguments ?? matchedEntry.arguments
                  const resolvedTaint = activeDispatched?.taintSource ?? matchedEntry.taintSource
                  matchedEntry = {
                    ...matchedEntry,
                    status: 'dispatched',
                    ...(resolvedName !== undefined ? { name: resolvedName } : {}),
                    ...(resolvedArgs !== undefined ? { arguments: resolvedArgs } : {}),
                    ...(resolvedTaint !== undefined ? { taintSource: resolvedTaint } : {}),
                  }
                }
              }
            }
          }
          if (matchedEntry === undefined && queue.length > 0) {
            const hasDispatched = queue.some(entry => entry.status === 'dispatched')
            const hasOnlyBlocked = queue.every(entry => entry.status === 'blocked')
            if (hasOnlyBlocked) {
              matchedEntry = queue.shift()
              isBlockedOnly = true
            } else if (hasDispatched) {
              const msgIsError = asRecord(data?.message)?.isError === true || data?.error !== undefined
              if (!msgIsError) {
                const dIdx = queue.findIndex(entry => entry.status === 'dispatched')
                matchedEntry = dIdx >= 0 ? queue.splice(dIdx, 1)[0] : queue.shift()
              } else {
                const bIdx = queue.findIndex(entry => entry.status === 'blocked')
                if (bIdx >= 0) {
                  // Fail closed under concurrent/ambiguous duplicate-callId overlap:
                  // consume the blocked entry while retaining taint from the active dispatched call.
                  const blockedEntry = queue.splice(bIdx, 1)[0]!
                  const activeDispatched = queue.find(entry => entry.status === 'dispatched')
                  const resolvedName = activeDispatched?.name ?? blockedEntry.name
                  const resolvedArgs = activeDispatched?.arguments ?? blockedEntry.arguments
                  const resolvedTaint = activeDispatched?.taintSource ?? blockedEntry.taintSource
                  matchedEntry = {
                    ...blockedEntry,
                    status: 'dispatched',
                    ...(resolvedName !== undefined ? { name: resolvedName } : {}),
                    ...(resolvedArgs !== undefined ? { arguments: resolvedArgs } : {}),
                    ...(resolvedTaint !== undefined ? { taintSource: resolvedTaint } : {}),
                  }
                } else {
                  const dIdx = queue.findIndex(entry => entry.status === 'dispatched')
                  matchedEntry = dIdx >= 0 ? queue.splice(dIdx, 1)[0] : queue.shift()
                }
              }
            } else {
              matchedEntry = queue.shift()
              if (matchedEntry?.status === 'blocked') {
                isBlockedOnly = true
              }
            }
          }
          if (queue.length === 0) {
            state.callDispositions.delete(callId)
          }
        }
      }

      if (isBlockedOnly) {
        state.blockedResultSeqs.add(seq)
        return
      }

      state.dispatchedResultSeqs.add(seq)

      let source: TaintSourceKind | undefined = matchedEntry?.taintSource
      if (source === undefined && callId !== undefined) {
        if (matchedEntry?.name !== undefined) {
          source = this.toolCallClassifier(matchedEntry.name, matchedEntry.arguments)
        }
        if (source === undefined) {
          source = state.pendingCallTaints.get(callId)
        }
        if (source === undefined) {
          const observed = state.observedToolCalls.get(callId)
          if (observed !== undefined) {
            source = this.toolCallClassifier(observed.name, observed.arguments)
          }
        }
      }
      if (source === undefined && typeof data?.name === 'string') {
        source = this.toolCallClassifier(data.name, undefined)
      }
      if (callId !== undefined && !state.callDispositions.get(callId)?.some(entry => entry.status === 'dispatched')) {
        state.pendingCallTaints.delete(callId)
      }
      if (source !== undefined) {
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

  discardBlockedToolCall(sessionId: string, callId: string): void {
    const state = this.getOrCreateState(sessionId)
    const session = this.sessions.get(sessionId)
    const queue = state.callDispositions.get(callId) ?? []
    let target: CallDispositionEntry | undefined
    for (let i = queue.length - 1; i >= 0; i -= 1) {
      if (queue[i]!.status === 'observed') {
        target = queue[i]!
        break
      }
    }
    const watermarkSeq = this.latestSessionSeq(session)
    if (target !== undefined) {
      target.status = 'blocked'
      target.watermarkSeq = Math.max(target.watermarkSeq, watermarkSeq)
    } else {
      queue.push({
        status: 'blocked',
        watermarkSeq,
      })
    }
    state.callDispositions.set(callId, queue)
    if (!queue.some(entry => entry.status === 'dispatched')) {
      state.pendingCallTaints.delete(callId)
      state.observedToolCalls.delete(callId)
    }
  }

  unblockDispatchedToolCall(
    sessionId: string,
    callId: string,
    toolName?: string,
    args?: unknown,
  ): void {
    const state = this.getOrCreateState(sessionId)
    const session = this.sessions.get(sessionId)
    if (session !== undefined) {
      for (const ev of session.snapshotEvents()) {
        if (ev.type === 'tool/result' && typeof ev.seq === 'number' && Number.isSafeInteger(ev.seq)) {
          const evCallId = extractToolResultCallId(asRecord(ev.data))
          if (evCallId === callId) {
            state.priorResultSeqs.add(ev.seq)
          }
        }
      }
    }
    const queue = state.callDispositions.get(callId) ?? []
    let target: CallDispositionEntry | undefined
    for (let i = queue.length - 1; i >= 0; i -= 1) {
      if (queue[i]!.status === 'observed') {
        target = queue[i]!
        break
      }
    }
    const watermarkSeq = this.latestSessionSeq(session)
    if (target !== undefined) {
      target.status = 'dispatched'
      if (toolName !== undefined) target.name = toolName
      if (args !== undefined) target.arguments = args
      if (target.taintSource === undefined && target.name !== undefined) {
        const autoSource = this.toolCallClassifier(target.name, target.arguments)
        if (autoSource !== undefined) target.taintSource = autoSource
      }
      target.watermarkSeq = Math.max(target.watermarkSeq, watermarkSeq)
    } else {
      const source = toolName !== undefined ? this.toolCallClassifier(toolName, args) : undefined
      queue.push({
        status: 'dispatched',
        ...(toolName !== undefined ? { name: toolName } : {}),
        ...(args !== undefined ? { arguments: args } : {}),
        ...(source !== undefined ? { taintSource: source } : {}),
        watermarkSeq,
      })
      target = queue[queue.length - 1]!
    }
    state.callDispositions.set(callId, queue)
    if (toolName !== undefined) {
      state.observedToolCalls.set(callId, { name: toolName, arguments: args })
      if (target.taintSource !== undefined) {
        state.pendingCallTaints.set(callId, target.taintSource)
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
    const session = this.sessions.get(sessionId)
    const source = extraSource ?? this.toolCallClassifier(toolName, args)
    const queue = state.callDispositions.get(callId) ?? []
    let target: CallDispositionEntry | undefined
    for (let i = queue.length - 1; i >= 0; i -= 1) {
      const entry = queue[i]!
      if (entry.status === 'observed' && entry.fromToolCallEvent && !entry.fromObserve) {
        target = entry
        break
      }
    }
    const watermarkSeq = this.latestSessionSeq(session)
    if (target !== undefined) {
      target.name = toolName
      target.arguments = args
      if (source !== undefined) target.taintSource = source
      target.fromObserve = true
      target.watermarkSeq = Math.max(target.watermarkSeq, watermarkSeq)
    } else {
      queue.push({
        status: 'observed',
        name: toolName,
        arguments: args,
        ...(source !== undefined ? { taintSource: source } : {}),
        fromObserve: true,
        watermarkSeq,
      })
    }
    state.callDispositions.set(callId, queue)
    state.observedToolCalls.set(callId, { name: toolName, arguments: args })
    if (source !== undefined) {
      state.pendingCallTaints.set(callId, source)
    }
  }

  markCallTaint(sessionId: string, callId: string, source: TaintSourceKind): void {
    if (source === 'taught-memory') return
    const state = this.getOrCreateState(sessionId)
    const queue = state.callDispositions.get(callId)
    if (queue !== undefined && queue.length > 0) {
      const hasActiveOrDispatched = queue.some(entry => entry.status !== 'blocked')
      if (!hasActiveOrDispatched) return
      let target: CallDispositionEntry | undefined
      for (let i = queue.length - 1; i >= 0; i -= 1) {
        const entry = queue[i]!
        if (entry.status === 'dispatched' && entry.taintSource === undefined) {
          target = entry
          break
        }
      }
      if (target === undefined) {
        for (let i = queue.length - 1; i >= 0; i -= 1) {
          const entry = queue[i]!
          if (entry.status !== 'blocked') {
            target = entry
            break
          }
        }
      }
      if (target !== undefined) {
        target.taintSource = source
      }
    } else {
      state.pendingCallTaints.set(callId, source)
    }
    const session = this.sessions.get(sessionId)
    if (session !== undefined) {
      // If tool/result was already appended for this execution, attach directly to its latest surface seq.
      const events = session.snapshotEvents()
      for (let i = events.length - 1; i >= 0; i -= 1) {
        const ev = events[i]!
        if (ev.type === 'tool/result' && typeof ev.seq === 'number' && Number.isSafeInteger(ev.seq)) {
          if (state.blockedResultSeqs.has(ev.seq) || state.priorResultSeqs.has(ev.seq)) {
            continue
          }
          const evCallId = extractToolResultCallId(asRecord(ev.data))
          if (evCallId === callId && session.surface.nodes.includes(ev.seq)) {
            if (!state.callDispositions.get(callId)?.some(entry => entry.status === 'dispatched')) {
              state.pendingCallTaints.delete(callId)
            }
            state.dispatchedResultSeqs.add(ev.seq)
            state.activeSurfaceTaints.set(Number(ev.seq), {
              seq: Number(ev.seq),
              source,
              clearsOnShadowByRayEpisodic: true,
              acquiredAt: this.now(),
            })
            state.taintedInCurrentTurn = true
            break
          }
        }
      }
    }
  }

  markSessionTaint(
    sessionId: string,
    input: { readonly source: TaintSourceKind; readonly seq?: number; readonly callId?: string; readonly inherited?: boolean },
  ): void {
    if (input.source === 'taught-memory') return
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
    if (source === 'taught-memory') return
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
