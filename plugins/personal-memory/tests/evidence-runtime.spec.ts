import { Context } from '@deepseek-ai/cordis'
import { MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { createToolResultMessage, ToolCallId } from '@deepseek-ai/dsh-llm'
import { SESSION_FORMAT_VERSION, SessionId, SessionLogOffset } from '@deepseek-ai/dsh-session'
import { Session } from '@deepseek-ai/dsh-session-store'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { originalToolEvidence, pageToolEvidence } from '../src/evidence-runtime.ts'
import { SessionEvidenceBridge } from '../src/evidence-service.ts'
import { MemoryStore } from '../src/store.ts'

const tempDirs: string[] = []

afterEach(async () => {
  await Promise.all(tempDirs.splice(0).map(dir => rm(dir, { recursive: true, force: true })))
})

function session() {
  const id = SessionId('evidence-runtime')
  return Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: 1,
      isSeeded: false,
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })
}

function appendCallAndResult(target: Session, name = 'read_file', content = 'result') {
  const callId = ToolCallId(`call-${target.seq}`)
  const call = target.append('tool/call', { turn: 1, step: 1, callId, name, arguments: '{"private":"argument"}' })
  const result = target.append('tool/result', {
    turn: 1,
    step: 1,
    message: createToolResultMessage({ callId, content: [{ type: 'text', text: content }], isError: false }),
    meta: { private: 'metadata' },
  }, { surfaceOp: 'append', sourceEventSeqs: [call.seq] })
  return result
}

describe('tool evidence runtime', () => {
  test('extracts only append-origin model-visible result content', () => {
    const target = session()
    const result = appendCallAndResult(target)
    const evidence = originalToolEvidence(target, result.seq)
    expect(evidence).toMatchObject({ eventSeq: result.seq, toolName: 'read_file', callId: result.data.message.source.callId, failed: false })
    expect(evidence?.text).toBe('{"content":[{"text":"result","type":"text"}],"isError":false}')
    expect(evidence?.text).not.toContain('metadata')
    expect(evidence?.text).not.toContain('argument')
  })

  test('retains append evidence when a later compaction replacement shadows it', () => {
    const target = session()
    const result = appendCallAndResult(target)
    const replacement = target.append('tool/result', { ...result.data,
      message: { ...result.data.message, content: [{ type: 'text', text: 'summary only' }] },
    }, { surfaceOp: { op: 'replace', startSeq: result.seq, endSeq: result.seq }, sourceEventSeqs: [result.seq] })
    expect(originalToolEvidence(target, result.seq)?.text).toContain('result')
    expect(originalToolEvidence(target, replacement.seq)).toBeUndefined()
  })

  test('has a stable digest after a cold JSON event round trip and shows content tampering', () => {
    const target = session()
    const result = appendCallAndResult(target)
    const first = originalToolEvidence(target, result.seq)!
    const snapshot = JSON.parse(JSON.stringify(target.snapshotEvents()))
    const cold = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
      header: target.header,
      events: snapshot,
      inheritedEventCount: SessionLogOffset(0),
      eventState: 'detached',
    }), { mode: 'create' })
    expect(originalToolEvidence(cold, result.seq)?.contentDigest).toBe(first.contentDigest)
    const changed = JSON.parse(JSON.stringify(target.snapshotEvents()))
    changed.find((event: { seq: number }) => event.seq === result.seq).data.message.content[0].text = 'tampered'
    const tampered = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
      header: target.header,
      events: changed,
      inheritedEventCount: SessionLogOffset(0),
      eventState: 'detached',
    }), { mode: 'create' })
    expect(originalToolEvidence(tampered, result.seq)?.contentDigest).not.toBe(first.contentDigest)
  })

  test('does not index an append copy as a new original observation', () => {
    const target = session()
    const result = appendCallAndResult(target)
    const copy = target.append('tool/result', result.data, { surfaceOp: 'append', sourceEventSeqs: [result.seq] })
    expect(originalToolEvidence(target, result.seq)).toBeDefined()
    expect(originalToolEvidence(target, copy.seq)).toBeUndefined()
    const forged = target.append('tool/result', result.data, { surfaceOp: 'append', sourceEventSeqs: result.sourceEventSeqs! })
    expect(originalToolEvidence(target, forged.seq)).toBeUndefined()
  })

  test('excludes memory tools, mismatched calls, and oversized originals', () => {
    const memory = session()
    const memoryResult = appendCallAndResult(memory, 'memory_search')
    expect(originalToolEvidence(memory, memoryResult.seq)).toBeUndefined()
    const target = session()
    const result = appendCallAndResult(target, 'read_file', 'x'.repeat(100))
    expect(originalToolEvidence(target, result.seq, 10)).toBeUndefined()

    const mismatched = session()
    const callId = ToolCallId('mismatched-call')
    mismatched.append('tool/call', { turn: 1, step: 1, callId, name: 'read_file', arguments: '{}' })
    const mismatchedResult = mismatched.append('tool/result', { turn: 2, step: 1,
      message: createToolResultMessage({ callId, content: [{ type: 'text', text: 'wrong turn' }], isError: false }),
    }, { surfaceOp: 'append' })
    expect(originalToolEvidence(mismatched, mismatchedResult.seq)).toBeUndefined()
  })

  test('pages from the middle without splitting Unicode surrogate pairs', () => {
    const value = { text: 'ab😀cdef' }
    expect(pageToolEvidence(value, 2, 1)).toEqual({ text: '😀', offset: 2, nextOffset: 4, totalChars: 8 })
    expect(pageToolEvidence(value, 4, 2)).toEqual({ text: 'cd', offset: 4, nextOffset: 6, totalChars: 8 })
    expect(() => pageToolEvidence(value, 3)).toThrow(RangeError)
    expect(() => pageToolEvidence(value, -1)).toThrow(RangeError)
    expect(() => pageToolEvidence(value, 0, Number.NaN)).toThrow(RangeError)
    expect(pageToolEvidence(value, 0, 99_999).text.length).toBeLessThanOrEqual(4_096)
  })

  test('SessionEvidenceBridge.snapshot() does not evict off-surface anchors when new on-surface reads exceed manifestLimit', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'pm-evidence-snapshot-stable-'))
    tempDirs.push(dir)
    const store = new MemoryStore({ path: join(dir, 'memory.sqlite') })
    try {
      const target = session()
      const ctx = new Context()
      const scope = {
        namespace: {
          mode: 'delivery' as const,
          principalDigest: 'a'.repeat(64),
          principalRecordId: 'principal-a',
          principalVersion: 1,
        },
        workspace: '/work/alpha',
        agentPreset: 'primary',
        sessionId: String(target.id),
      }
      const bridge = new SessionEvidenceBridge(ctx, store.evidence, {
        maxSourceBytes: 65_536,
        manifestMaxBytes: 16_384,
        manifestLimit: 3,
        scope: () => scope,
        allowTool: () => true,
        revalidate: async () => true,
      })

      // 1. Append 3 historical read results and shadow them off the active surface (e.g. via prior-turn compaction)
      const historicalSeqs: number[] = []
      for (let i = 1; i <= 3; i += 1) {
        const res = appendCallAndResult(target, 'read', `hist-${i}`)
        const ev = originalToolEvidence(target, res.seq)!
        store.evidence.record(scope, {
          eventSeq: res.seq,
          toolName: ev.toolName,
          sourcePath: `/work/alpha/hist-${i}.txt`,
          sourceTargetDigest: 'c'.repeat(64),
          callId: ev.callId,
          contentDigest: ev.contentDigest,
          observedAt: 1_000 + i,
        })
        historicalSeqs.push(Number(res.seq))
      }
      // Replace each historical read result individually so those 3 original eventSeqs are now off-surface
      for (const histSeq of historicalSeqs) {
        const origEv = target.eventAt(histSeq as never)
        if (origEv?.type !== 'tool/result') throw new Error('expected tool/result')
        target.append('tool/result', {
          ...origEv.data,
          message: { ...origEv.data.message, content: [{ type: 'text', text: 'compacted' }] },
        }, { surfaceOp: { op: 'replace', startSeq: histSeq as never, endSeq: histSeq as never }, sourceEventSeqs: [histSeq as never] })
      }

      const fakeAgent = { id: target.id, session: target } as never
      const beforeReads = bridge.snapshot(fakeAgent)
      expect(beforeReads).toContain(`"eventSeq":${historicalSeqs[0]}`)
      expect(beforeReads).toContain(`"eventSeq":${historicalSeqs[1]}`)
      expect(beforeReads).toContain(`"eventSeq":${historicalSeqs[2]}`)

      // 2. Append 4 NEW on-surface read results (exceeding manifestLimit=3!) and record their anchors
      for (let i = 4; i <= 7; i += 1) {
        const res = appendCallAndResult(target, 'read', `live-${i}`)
        const ev = originalToolEvidence(target, res.seq)!
        store.evidence.record(scope, {
          eventSeq: res.seq,
          toolName: ev.toolName,
          sourcePath: `/work/alpha/live-${i}.txt`,
          sourceTargetDigest: 'd'.repeat(64),
          callId: ev.callId,
          contentDigest: ev.contentDigest,
          observedAt: 2_000 + i,
        })
      }

      // 3. Snapshot MUST remain byte-identical (no mid-turn runtime-context snapshot churn!)
      const afterReads = bridge.snapshot(fakeAgent)
      expect(afterReads).toBe(beforeReads)
    } finally {
      store.close()
    }
  })
})
