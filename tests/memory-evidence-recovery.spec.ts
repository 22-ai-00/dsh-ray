import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import type { Agent, AgentHandle } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies, provideWorkingDirectoryFixture } from '@deepseek-ai/dsh-agent-loop-testkit'
import { createUserMessage, LlmAdapter, ToolCallId, type GenerateOptions, type StreamChunk } from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import LocalFileSystem from '@deepseek-ai/dsh-fs-local'
import * as FileTools from '@deepseek-ai/dsh-tool-fs'
import TokenMeter from '@deepseek-ai/dsh-token-meter'
import ToolResultPruner from '@deepseek-ai/dsh-compaction-tool-result-pruner'
import { LocalAttachmentStore } from '@deepseek-ai/dsh-attachment-local'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { PersonalMemoryService } from '../plugins/personal-memory/src/service.ts'
import { DatabaseSync } from 'node:sqlite'
import { mkdtemp, readFile, realpath, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, expect, test } from 'vitest'

const roots: string[] = []
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))) })

type Reply = string | { name: string; args: Record<string, unknown> }
class ScriptAdapter extends LlmAdapter {
  requests: GenerateOptions[] = []
  constructor(private readonly reply: (request: GenerateOptions, index: number) => Reply, private readonly adapterOptions: { imageCapable?: boolean } = {}) { super() }
  override resolveModel(provider: string, model: string) {
    return Promise.resolve({ provider, id: model, name: model, ...(this.adapterOptions.imageCapable ? { inputModalities: ['text', 'image'] as const } : {}) })
  }
  override async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    const reply = this.reply(options, this.requests.length)
    this.requests.push(options)
    if (typeof reply === 'string') {
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: reply }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
    } else {
      const id = ToolCallId(`evidence-call-${this.requests.length}`)
      const args = JSON.stringify(reply.args)
      yield { type: 'block-start', index: 0, blockType: 'tool-call' }
      yield { type: 'tool-call-delta', index: 0, id, name: reply.name, argumentsDelta: args }
      yield { type: 'block-end', index: 0, block: { type: 'tool-call', id, name: reply.name, arguments: args } }
    }
    yield { type: 'usage', usage: { inputTokens: 100, outputTokens: 20 } }
    yield { type: 'finish', reason: { kind: typeof reply === 'string' ? 'stop' : 'tool-calls' } }
  }
}

async function host(root: string, adapter: ScriptAdapter, options: { ownerVersion?: number; revoked?: boolean; denySource?: boolean; denyFile?: boolean; denyPipeline?: boolean; unregistered?: boolean; budgeted?: 'execute' | 'read'; pruneThresholdChars?: number; pruneHeadChars?: number; pruneTailChars?: number; imageStore?: boolean; imageTool?: boolean; unrelatedContext?: string; evidenceManifestLimit?: number; evidenceManifestMaxBytes?: number } = {}) {
  const ctx = new Context()
  try {
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: 'Use current verified evidence.', includeRuntimeContext: true } })
  provideWorkingDirectoryFixture(ctx, root)
  if (options.unrelatedContext) ctx.systemPrompt.context({ name: 'fixture:unrelated-context', order: 239, text: () => options.unrelatedContext! })
  await ctx.plugin(Loader, { baseUrl: import.meta.url })
  await ctx.loader.create({ name: '@deepseek-ai/dsh-session-persistence-jsonl', config: { root: join(root, 'sessions'), compression: 'none', packChunks: false, writeBatchMaxDelayMs: 1 } })
  await ctx.loader.await()
  await ctx.plugin(TokenMeter)
  await ctx.plugin(ToolResultPruner, { thresholdChars: options.pruneThresholdChars ?? 8_192, headChars: options.pruneHeadChars ?? 4_096, tailChars: options.pruneTailChars ?? 1_024 })
  ctx.on('agent/pre-step', ({ agent }, next) => {
    const events = agent.session.snapshotEvents()
    if (events.some(event => event.type === 'tool/result')
      && !events.some(event => event.type === 'compaction/prune')) {
      ctx.toolResultPruner.pruneSession(agent.session)
    }
    return next()
  })
  ctx.provide('assistantDelivery', {
    preferencePrincipalForAgent: (agent: Agent) => options.revoked ? undefined : ({
      scope: { workspace: root, preset: 'primary' }, principalId: 'owner:public-fixture',
      principalLineage: { principalRecordId: 'owner-record', principalVersion: options.ownerVersion ?? 1 },
      sessionId: String(agent.session.id), bindingId: 'fixture-binding', bindingVersion: 1, bindingGeneration: 1,
    }),
  } as never)
  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    rayHome: false,
    budgets: [{ id: 'evidence-reads', metric: 'operations', limit: 10, periodMs: 60_000, scope: 'subject' }], rules: [
      { id: 'memory', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root }, actions: ['search', 'snapshot'], resource: { kind: 'memory', id: '*' } },
      { id: 'evidence-read', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root }, actions: ['execute'], resource: { kind: 'tool', id: 'memory_read_evidence' } },
      { id: 'other-file', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root }, actions: ['read'], resource: { kind: 'filesystem', id: join(root, 'other.txt') } },
      { id: 'file', ...(options.budgeted === 'read' ? { budget: { id: 'evidence-reads', amount: 1 } } : {}), effect: options.denyFile ? 'deny' : 'allow', subject: { kind: 'agent', id: 'primary', workspace: root }, actions: ['read'], resource: { kind: 'filesystem', id: join(root, 'journal.txt') } },
      { id: 'source', ...(options.budgeted === 'execute' ? { budget: { id: 'evidence-reads', amount: 1 } } : {}), effect: options.denySource ? 'deny' : 'allow', subject: { kind: 'agent', id: 'primary', workspace: root }, actions: ['execute'], resource: { kind: 'tool', id: 'read' } },
      ...(options.imageTool ? [
        { id: 'image-source', effect: 'allow' as const, subject: { kind: 'agent', id: 'primary', workspace: root }, actions: ['execute'], resource: { kind: 'tool', id: 'read_image' } },
        { id: 'image-file', effect: 'allow' as const, subject: { kind: 'agent', id: 'primary', workspace: root }, actions: ['read'], resource: { kind: 'filesystem', id: join(root, 'diagram.png') } },
      ] : []),
    ],
  })
  await ctx.plugin(PersonalMemoryService, {
    databasePath: join(root, 'memory.sqlite'),
    reconcileIntervalMs: 0,
    ...(options.evidenceManifestLimit === undefined ? {} : { evidenceManifestLimit: options.evidenceManifestLimit }),
    ...(options.evidenceManifestMaxBytes === undefined ? {} : { evidenceManifestMaxBytes: options.evidenceManifestMaxBytes }),
  })
  if (options.imageStore) new LocalAttachmentStore(ctx, {
    dshHome: join(root, 'dsh-home'), maxImageBytes: 1_024, maxImagesPerMessage: 4,
    maxMessageImageBytes: 4_096, maxImagePixels: 1_000_000, maxImageDimension: 1_000,
  })
  await ctx.plugin(LocalFileSystem, { cwd: root })
  if (!options.unregistered) await ctx.plugin(FileTools, { readMaxLineLength: 32_000, readMaxBytes: 64_000 })
  const trackedTool = options.imageTool ? 'read_image' : 'read'
  let executions = 0
  ctx.on('tools/execute', async (exec, next) => { if (exec.name === trackedTool) executions++; return next() })
  if (options.denyPipeline) ctx.on('tools/pre-execute', async (exec, next) =>
    exec.name === trackedTool ? { kind: 'deny', reason: 'resource provider revoked' } : next())
  ctx.on('agent/created', ({ agent }) => {
    agent.session.append('sandbox/mode', { mode: 'danger-full-access' })
    agent.session.append('approval/policy', { policy: 'never' })
    agent.session.append('assistant-policy/approval-reviewer', { reviewer: 'none' })
  })
  ctx.llm.registerAdapter(['evidence-fixture'], adapter)
  await ctx.plugin(AgentLoop, { agents: [] })
  return { ctx, executions: () => executions }
  } catch (error) { await ctx.fiber.dispose(); throw error }
}

test.each(['changed-owner', 'revoked-owner'] as const)(
  'same live Session drops old evidence after %s while preserving other context', async mode => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-live-evidence-')))
    roots.push(root)
    await writeFile(join(root, 'journal.txt'), `report-start:${'a'.repeat(12_000)}NEEDLE=journal-v2${'b'.repeat(12_000)}:report-end`)
    const unrelated = 'Other provider keeps <session_tool_evidence>its own literal</session_tool_evidence>.'
    const authority = { ownerVersion: 1, revoked: false, unrelatedContext: unrelated }
    const adapter = new ScriptAdapter((_request, index) => index === 0
      ? { name: 'read', args: { file_path: 'journal.txt' } } : 'Finished this step.')
    const fixture = await host(root, adapter, authority)
    let handle: AgentHandle | undefined
    try {
      handle = await fixture.ctx.agents.create({ sessionId: SessionId(`live-evidence-${mode}`),
        meta: { cwd: root, agentPreset: 'primary' }, agentOptions: { provider: 'evidence-fixture', model: 'fixture' } })
      await prompt(handle, 'Capture the journal report.')
      const db = new DatabaseSync(join(root, 'memory.sqlite'), { readOnly: true })
      let reference: string
      try { reference = String(db.prepare('SELECT reference FROM memory_evidence_anchors').get()!.reference) }
      finally { db.close() }
      expect(adapter.requests).toHaveLength(2)
      expect(JSON.stringify(adapter.requests[1]!.messages)).toContain(reference)
      const before = adapter.requests[1]!.messages.find(message => message.source.kind === 'runtime-context'
        && JSON.stringify(message).includes(reference))!
      expect(before.source).toMatchObject({ form: 'snapshot', sections: [
        { name: 'fixture:unrelated-context', text: unrelated },
        { name: 'personal-memory:tool-evidence' },
      ] })

      if (mode === 'changed-owner') authority.ownerVersion = 2
      else authority.revoked = true
      await prompt(handle, 'Continue with current authority.')
      expect(adapter.requests).toHaveLength(3)
      const messages = adapter.requests[2]!.messages
      expect(JSON.stringify(messages)).not.toContain(reference)
      const oldContext = messages[adapter.requests[1]!.messages.indexOf(before)]!
      expect(oldContext.content).toEqual([{ type: 'text', text: expect.stringContaining(unrelated) }])
      expect(oldContext.source).toMatchObject({ form: 'snapshot', sections: [
        { name: 'fixture:unrelated-context', text: unrelated },
      ] })
      expect(JSON.stringify(oldContext)).toContain('<session_tool_evidence>its own literal</session_tool_evidence>')
    } finally { await handle?.dispose(); await fixture.ctx.fiber.dispose() }
  },
)

async function prompt(handle: AgentHandle, text: string) {
  handle.agent.followup(createUserMessage({ source: { kind: 'user' }, content: [{ type: 'text', text }] }))
  await handle.agent.whenIdle()
  const last = handle.agent.session.snapshotEvents().filter(event => event.type === 'turn/end').at(-1)
  expect(last, JSON.stringify(last))
    .toMatchObject({ data: { reason: { kind: 'completed' } } })
}

test.each(['current-owner', 'changed-owner', 'revoked-owner', 'denied-tool', 'changed-original', 'denied-file', 'pipeline-deny', 'restricted-tool', 'unregistered-tool', 'missing-file', 'missing-anchor', 'missing-source', 'budgeted-execute', 'budgeted-file', 'retargeted-file'] as const)(
  'native original evidence survives prune and disk reopen: %s', async mode => {
    // Policy grants use the filesystem provider's canonical execution path.
    // macOS temporary paths can otherwise retain the /var -> /private/var alias.
    const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-tool-evidence-')))
    roots.push(root)
    await writeFile(join(root, 'journal.txt'), `report-start:${'a'.repeat(12_000)}NEEDLE=journal-v2${'b'.repeat(12_000)}:report-end`)
    const id = SessionId('original-evidence-session')
    const capture = new ScriptAdapter((_request, index) => index === 0 ? { name: 'read', args: { file_path: 'journal.txt' } } : 'Captured a historical report.')
    const first = await host(root, capture)
    let handle: AgentHandle | undefined
    let reference = ''; let sourcePath = ''
    try {
      handle = await first.ctx.agents.create({ sessionId: id, meta: { cwd: root, agentPreset: 'primary' }, agentOptions: { provider: 'evidence-fixture', model: 'fixture' } })
      await prompt(handle, 'Capture the journal report.')
      expect(first.executions(), JSON.stringify(handle.agent.session.snapshotEvents().filter(event => event.type === 'tool/result').map(event => ({ seq: event.seq, failed: event.data.message.isError })))).toBe(1)
      const db = new DatabaseSync(join(root, 'memory.sqlite'), { readOnly: true })
      try {
        const anchors = db.prepare('SELECT reference, content_digest FROM memory_evidence_anchors').all()
        expect(anchors).toHaveLength(1)
        reference = String(anchors[0]!.reference)
        expect(db.prepare('SELECT count(*) AS n FROM memory_records').get()).toMatchObject({ n: 0 })
      } finally { db.close() }
      expect(reference).toMatch(/^dsh-evidence:v1:[0-9a-f]{64}$/u)
      const pruned = handle.agent.session.snapshotEvents().filter(event => event.type === 'compaction/prune')
      expect(pruned).toHaveLength(1)
      expect(JSON.stringify(handle.agent.session.deriveMessages())).not.toContain('NEEDLE=journal-v2')
      expect(handle.agent.session.eventAt(pruned[0]!.data.shadowedSeqs[0])?.type).toBe('tool/result')
      expect(await first.ctx.sessions.flush(handle.agent.session)).toBe(true)
      sourcePath = first.ctx.sessionPersistence.locate(handle.agent.session.header)!.path
      expect(await readFile(sourcePath, 'utf8')).toContain('NEEDLE=journal-v2')
    } finally { await handle?.dispose(); await first.ctx.fiber.dispose() }

    if (mode === 'changed-original') {
      const raw = await readFile(sourcePath, 'utf8')
      let changed = 0
      const altered = raw.split('\n').map(line => {
        if (line === '') return line
        const value = JSON.parse(line)
        if (value.type !== 'tool/result' || value.surfaceOp !== 'append') return line
        const text = value.data.message.content[0].text
        if (!text.includes('NEEDLE=journal-v2')) return line
        value.data.message.content[0].text = text.replace('NEEDLE=journal-v2', 'BROKEN=journal-v2')
        changed++
        return JSON.stringify(value)
      }).join('\n')
      expect(changed).toBe(1)
      await writeFile(sourcePath, altered)
    }
    if (mode === 'missing-anchor') {
      const db = new DatabaseSync(join(root, 'memory.sqlite'))
      try { db.exec('DELETE FROM memory_evidence_anchors') } finally { db.close() }
    }
    if (mode === 'missing-source') {
      const rows = (await readFile(sourcePath, 'utf8')).trimEnd().split('\n')
      const callIndex = rows.findIndex(row => JSON.parse(row).type === 'tool/call')
      expect(callIndex).toBeGreaterThan(0)
      await writeFile(sourcePath, rows.slice(0, callIndex).join('\n') + '\n')
    }
    if (mode === 'missing-file') await rm(join(root, 'journal.txt'))
    else await writeFile(join(root, 'journal.txt'), 'NEEDLE=journal-v3')
    if (mode === 'retargeted-file') {
      await writeFile(join(root, 'other.txt'), 'NEEDLE=journal-v3')
      await rm(join(root, 'journal.txt'))
      await symlink('other.txt', join(root, 'journal.txt'))
    }
    const recovery = new ScriptAdapter((request, index) => {
      const text = JSON.stringify(request.messages)
      if (index === 0) {
        expect(text).not.toContain('NEEDLE=journal-v2')
        if (mode === 'current-owner') {
          expect(text).toContain(reference)
          expect(text).toContain('historical-unverified')
        } else if (mode === 'changed-original' || mode === 'missing-source') expect(text).toContain('unavailable')
        else if (!['denied-file', 'pipeline-deny', 'missing-file', 'budgeted-file', 'retargeted-file'].includes(mode)) expect(text).not.toContain('<session_tool_evidence>')
        return { name: 'memory_read_evidence', args: { reference, query: 'NEEDLE=', max_chars: 256 } }
      }
      if (mode !== 'current-owner') {
        expect(text).not.toContain('NEEDLE=journal-v2')
        expect(text).not.toContain('BROKEN=journal-v2')
        return 'Historical evidence is unavailable; do not use it.'
      }
      if (index === 1) {
        expect(text, JSON.stringify(request.messages.at(-1))).toContain('NEEDLE=journal-v2')
        expect(text).toContain('historical-unverified')
        expect(text).toContain('matched')
        return { name: 'read', args: { file_path: 'journal.txt' } }
      }
      expect(text).toContain('NEEDLE=journal-v3')
      return 'Current journal is v3; the recovered v2 observation was stale.'
    })
    const second = await host(root, recovery, {
      ...(mode === 'changed-owner' ? { ownerVersion: 2 } : {}),
      ...(mode === 'revoked-owner' ? { revoked: true } : {}),
      ...(mode === 'denied-tool' ? { denySource: true } : {}),
      ...(mode === 'denied-file' ? { denyFile: true } : {}),
      ...(mode === 'pipeline-deny' ? { denyPipeline: true } : {}),
      ...(mode === 'unregistered-tool' ? { unregistered: true } : {}),
      ...(mode === 'budgeted-execute' ? { budgeted: 'execute' as const } : {}),
      ...(mode === 'budgeted-file' ? { budgeted: 'read' as const } : {}),
    })
    handle = undefined
    try {
      handle = await second.ctx.agents.resume({ resumeSessionId: id, ...(mode === 'restricted-tool' ? { setup: (agentCtx: Context) => { agentCtx.tools.restrict({ deny: ['read'] }) } } : {}), agentOptions: { provider: 'evidence-fixture', model: 'fixture' } })
      await prompt(handle, 'Recover the original report, then check current state before deciding.')
      expect(recovery.requests).toHaveLength(mode === 'current-owner' ? 3 : 2)
      expect(second.executions()).toBe(mode === 'current-owner' ? 2 : 0)
      expect(handle.agent.session.header.id).toBe(id)
      if (mode === 'budgeted-execute' || mode === 'budgeted-file') {
        const db = new DatabaseSync(join(root, 'policy.sqlite'), { readOnly: true })
        try { expect(db.prepare('SELECT count(*) AS n FROM budget_reservations').get()).toMatchObject({ n: 0 }) } finally { db.close() }
      }
    } finally { await handle?.dispose(); await second.ctx.fiber.dispose() }
  },
)

// A real 1x1 PNG: exercises the actual attachment store, image block, and
// vision-route gate rather than a synthesized tool result. The local store
// normalizes it to a 1x1 image/webp, so the envelope honestly reports webp.
const onePixelPngBase64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII='
// The "<media> image, WxH px" phrase is assembled only in the text envelope;
// the adjacent image block keeps mediaType/dimensions as separate fields.
const IMAGE_ENVELOPE_NEEDLE = 'image/webp image, 1x1 px'

test('read_image evidence survives prune, reopen, and replays through the vision route', async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-image-evidence-')))
  roots.push(root)
  await writeFile(join(root, 'diagram.png'), Buffer.from(onePixelPngBase64, 'base64'))
  const id = SessionId('image-evidence-session')
  // The envelope is ~90+ code points; a 60-char budget prunes its middle while
  // the adjacent image block is retained. Chosen independently of displayPath
  // length (20 head + 39 marker + 1 tail === 60 <= 60).
  const prune = { pruneThresholdChars: 60, pruneHeadChars: 20, pruneTailChars: 1 }
  const capture = new ScriptAdapter((_request, index) =>
    index === 0 ? { name: 'read_image', args: { file_path: 'diagram.png' } } : 'Captured a historical diagram.', { imageCapable: true })
  const first = await host(root, capture, { imageStore: true, imageTool: true, ...prune })
  let handle: AgentHandle | undefined
  let reference = ''
  try {
    handle = await first.ctx.agents.create({ sessionId: id, meta: { cwd: root, agentPreset: 'primary' }, agentOptions: { provider: 'evidence-fixture', model: 'fixture' } })
    await prompt(handle, 'Capture the diagram.')
    expect(first.executions()).toBe(1)
    // The real pipeline emitted a text envelope beside an image attachment block.
    const original = handle.agent.session.snapshotEvents().find(event => event.type === 'tool/result')
    expect(JSON.stringify(original)).toContain(IMAGE_ENVELOPE_NEEDLE)
    expect(JSON.stringify(original)).toContain('"type":"image"')
    const db = new DatabaseSync(join(root, 'memory.sqlite'), { readOnly: true })
    try {
      const anchors = db.prepare('SELECT reference, tool_name FROM memory_evidence_anchors').all()
      expect(anchors).toHaveLength(1)
      expect(anchors[0]).toMatchObject({ tool_name: 'read_image' })
      reference = String(anchors[0]!.reference)
    } finally { db.close() }

    const pruned = handle.agent.session.snapshotEvents().filter(event => event.type === 'compaction/prune')
    expect(pruned).toHaveLength(1)
    expect(JSON.stringify(handle.agent.session.deriveMessages())).not.toContain(IMAGE_ENVELOPE_NEEDLE)
    expect(await first.ctx.sessions.flush(handle.agent.session)).toBe(true)
    const sourcePath = first.ctx.sessionPersistence.locate(handle.agent.session.header)!.path
    expect(await readFile(sourcePath, 'utf8')).toContain(IMAGE_ENVELOPE_NEEDLE)
  } finally { await handle?.dispose(); await first.ctx.fiber.dispose() }

  const recovery = new ScriptAdapter((request, index) => {
    const text = JSON.stringify(request.messages)
    if (index === 0) {
      expect(text).toContain(reference)
      expect(text).toContain('historical-unverified')
      expect(text).not.toContain(IMAGE_ENVELOPE_NEEDLE)
      return { name: 'memory_read_evidence', args: { reference, query: '1x1 px', max_chars: 512 } }
    }
    // The replay returns a FRESH volatile attachmentId, yet matching rests on
    // target identity/version rather than the image body, so the historical
    // envelope text is recoverable verbatim.
    expect(text, JSON.stringify(request.messages.at(-1))).toContain(IMAGE_ENVELOPE_NEEDLE)
    expect(text).toContain('matched')
    expect(text).toContain('historical-unverified')
    return 'Recovered the historical diagram observation.'
  }, { imageCapable: true })
  const second = await host(root, recovery, { imageStore: true, imageTool: true, ...prune })
  handle = undefined
  try {
    handle = await second.ctx.agents.resume({ resumeSessionId: id, agentOptions: { provider: 'evidence-fixture', model: 'fixture' } })
    await prompt(handle, 'Recover the original diagram observation.')
    expect(recovery.requests).toHaveLength(2)
    // Exactly one nested replay of read_image; it must not register a new anchor.
    expect(second.executions()).toBe(1)
    const db = new DatabaseSync(join(root, 'memory.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT count(*) AS n FROM memory_evidence_anchors').get()).toMatchObject({ n: 1 })
    } finally { db.close() }
  } finally { await handle?.dispose(); await second.ctx.fiber.dispose() }
})

test('read_image evidence stays unavailable when the recovery route is not image-capable', async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-image-evidence-deny-')))
  roots.push(root)
  await writeFile(join(root, 'diagram.png'), Buffer.from(onePixelPngBase64, 'base64'))
  const id = SessionId('image-evidence-deny-session')
  const prune = { pruneThresholdChars: 60, pruneHeadChars: 20, pruneTailChars: 1 }
  // The observing session used a vision-capable route, so the anchor is real.
  const capture = new ScriptAdapter((_request, index) =>
    index === 0 ? { name: 'read_image', args: { file_path: 'diagram.png' } } : 'Captured a historical diagram.', { imageCapable: true })
  const first = await host(root, capture, { imageStore: true, imageTool: true, ...prune })
  let handle: AgentHandle | undefined
  let reference = ''
  try {
    handle = await first.ctx.agents.create({ sessionId: id, meta: { cwd: root, agentPreset: 'primary' }, agentOptions: { provider: 'evidence-fixture', model: 'fixture' } })
    await prompt(handle, 'Capture the diagram.')
    const db = new DatabaseSync(join(root, 'memory.sqlite'), { readOnly: true })
    try {
      const anchors = db.prepare('SELECT reference FROM memory_evidence_anchors').all()
      expect(anchors).toHaveLength(1)
      reference = String(anchors[0]!.reference)
    } finally { db.close() }
    expect(handle.agent.session.snapshotEvents().filter(event => event.type === 'compaction/prune')).toHaveLength(1)
    await first.ctx.sessions.flush(handle.agent.session)
  } finally { await handle?.dispose(); await first.ctx.fiber.dispose() }

  // Recovery runs on a text-only route: production assertImageCapableRoute
  // refuses the nested read_image replay, so revalidation fails closed.
  const recovery = new ScriptAdapter((request, index) => {
    const text = JSON.stringify(request.messages)
    if (index === 0) return { name: 'memory_read_evidence', args: { reference, query: '1x1 px', max_chars: 512 } }
    expect(text).toContain('unavailable')
    expect(text).not.toContain(IMAGE_ENVELOPE_NEEDLE)
    return 'Historical image evidence is unavailable on this model route.'
  })
  const second = await host(root, recovery, { imageStore: true, imageTool: true, ...prune })
  handle = undefined
  try {
    handle = await second.ctx.agents.resume({ resumeSessionId: id, agentOptions: { provider: 'evidence-fixture', model: 'fixture' } })
    await prompt(handle, 'Recover the original diagram observation.')
    expect(recovery.requests).toHaveLength(2)
    // The replay was genuinely attempted once (then refused by the vision gate).
    expect(second.executions()).toBe(1)
  } finally { await handle?.dispose(); await second.ctx.fiber.dispose() }
})

test('preserves retained runtime-context snapshot and KV-cache prefix across unchanged steps when tool evidence is active, then strips immediately on authority change', async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-evidence-cache-stable-')))
  roots.push(root)
  await writeFile(join(root, 'journal.txt'), `start:${'x'.repeat(12_000)}END`)
  const authority = { ownerVersion: 1, revoked: false }
  const adapter = new ScriptAdapter((_request, index) => {
    if (index === 0) return { name: 'read', args: { file_path: 'journal.txt' } }
    return `Reply step ${index}`
  })
  const fixture = await host(root, adapter, authority)
  let handle: AgentHandle | undefined
  try {
    handle = await fixture.ctx.agents.create({
      sessionId: SessionId('evidence-cache-stable-session'),
      meta: { cwd: root, agentPreset: 'primary' },
      agentOptions: { provider: 'evidence-fixture', model: 'fixture' },
    })
    // Turn 1: triggers read + prune, causing step 2 to attach personal-memory:tool-evidence.
    await prompt(handle, 'Read the journal.')
    expect(adapter.requests).toHaveLength(2)
    const runtimeContextsAfterTurn1 = adapter.requests[1]!.messages.filter(m => m.source.kind === 'runtime-context')
    expect(runtimeContextsAfterTurn1).toHaveLength(1)
    const genAfterTurn1 = handle.agent.session.surface.contentGeneration

    // Turns 2..4 with unchanged authority & evidence must NOT duplicate runtime-context or bump contentGeneration.
    await prompt(handle, 'Follow-up 1.')
    await prompt(handle, 'Follow-up 2.')
    await prompt(handle, 'Follow-up 3.')
    expect(adapter.requests).toHaveLength(5)
    for (const reqIdx of [2, 3, 4]) {
      const rcMsgs = adapter.requests[reqIdx]!.messages.filter(m => m.source.kind === 'runtime-context')
      expect(rcMsgs).toHaveLength(1)
      expect(rcMsgs[0]!.source).toMatchObject({
        form: 'snapshot',
        sections: expect.arrayContaining([
          expect.objectContaining({ name: 'personal-memory:tool-evidence' }),
        ]),
      })
    }
    expect(handle.agent.session.surface.contentGeneration).toBe(genAfterTurn1)

    // Once owner authority rotates, the retained evidence section must still be stripped immediately.
    authority.ownerVersion = 2
    await prompt(handle, 'After owner rotation.')
    expect(adapter.requests).toHaveLength(6)
    const afterRotateMessages = adapter.requests[5]!.messages
    expect(JSON.stringify(afterRotateMessages)).not.toContain('dsh-evidence:v1:')
  } finally {
    await handle?.dispose()
    await fixture.ctx.fiber.dispose()
  }
})

test('preserves earlier authorized tool-evidence snapshots across unrelated context updates and incremental pruning without clobbering RuntimeContextProjection, then strips all snapshots on authority change', async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-evidence-multi-snap-')))
  roots.push(root)
  await writeFile(join(root, 'journal.txt'), `start1:${'a'.repeat(12_000)}END1`)
  await writeFile(join(root, 'other.txt'), `start2:${'b'.repeat(12_000)}END2`)
  let dynamicUnrelated = 'unrelated-v1'
  const authority = { ownerVersion: 1, revoked: false, unrelatedContext: 'unrelated-v1' }
  const adapter = new ScriptAdapter((_request, index) => {
    if (index === 0) return { name: 'read', args: { file_path: 'journal.txt' } }
    if (index === 3) return { name: 'read', args: { file_path: 'other.txt' } }
    return `Reply step ${index}`
  })
  const fixture = await host(root, adapter, authority)
  // Register a dynamic unrelated runtime-context section to force a second runtime-context snapshot.
  fixture.ctx.systemPrompt.context({ name: 'fixture:dynamic-unrelated', order: 238, text: () => dynamicUnrelated })
  let handle: AgentHandle | undefined
  try {
    handle = await fixture.ctx.agents.create({
      sessionId: SessionId('evidence-multi-snap-session'),
      meta: { cwd: root, agentPreset: 'primary' },
      agentOptions: { provider: 'evidence-fixture', model: 'fixture' },
    })
    // Turn 1: step 1 emits runtime-context #1 (unrelated-v1 only); after read+prune, step 2 emits
    // runtime-context #2 (unrelated-v1 + evidence row 1).
    await prompt(handle, 'Read journal.')
    expect(adapter.requests).toHaveLength(2)
    const genAfterT1 = handle.agent.session.surface.contentGeneration

    // Turn 2: unrelated provider changes -> runtime-context #3 appended (unrelated-v2 + evidence row 1);
    // snapshot #2 stays intact (no replace!).
    dynamicUnrelated = 'unrelated-v2'
    await prompt(handle, 'Unrelated context changed.')
    expect(adapter.requests).toHaveLength(3)
    expect(handle.agent.session.surface.contentGeneration).toBe(genAfterT1)
    const rcAfterT2 = adapter.requests[2]!.messages.filter(m => m.source.kind === 'runtime-context')
    expect(rcAfterT2).toHaveLength(3)
    const rcEvidenceAfterT2 = rcAfterT2.filter(m =>
      m.source.kind === 'runtime-context'
      && m.source.form === 'snapshot'
      && m.source.sections.some(s => s.name === 'personal-memory:tool-evidence'),
    )
    expect(rcEvidenceAfterT2).toHaveLength(2)

    // Turn 3: reads other.txt and prunes it explicitly -> runtime-context #3 appended with [row 1, row 2];
    // earlier snapshots #1 and #2 carry a still-authorized subset so they are NOT stripped via replace!
    fixture.ctx.on('agent/pre-step', ({ agent }, next) => {
      fixture.ctx.toolResultPruner.pruneSession(agent.session)
      return next()
    }, { prepend: true })
    await prompt(handle, 'Read other.')
    expect(adapter.requests).toHaveLength(5)
    const replaceRuntimeEvents = handle.agent.session.snapshotEvents().filter(
      ev => ev.type === 'user/message'
        && ev.data.source.kind === 'runtime-context'
        && ev.surfaceOp !== 'append',
    )
    expect(replaceRuntimeEvents).toHaveLength(0)

    // Turn 4: unchanged follow-up must NOT duplicate runtime-context again.
    const rcCountBeforeT4 = adapter.requests[4]!.messages.filter(m => m.source.kind === 'runtime-context').length
    await prompt(handle, 'Steady follow-up.')
    expect(adapter.requests).toHaveLength(6)
    expect(adapter.requests[5]!.messages.filter(m => m.source.kind === 'runtime-context')).toHaveLength(rcCountBeforeT4)

    // Turn 5: owner rotation MUST strip ALL retained snapshots (#1, #2, #3) immediately.
    authority.ownerVersion = 2
    await prompt(handle, 'After owner rotation.')
    expect(adapter.requests).toHaveLength(7)
    expect(JSON.stringify(adapter.requests[6]!.messages)).not.toContain('dsh-evidence:v1:')
  } finally {
    await handle?.dispose()
    await fixture.ctx.fiber.dispose()
  }
})

test.each(['manifest-limit', 'manifest-max-bytes'] as const)(
  'preserves KV-cache prefix when newer pruned tool results displace older authorized rows out of %s window, then strips immediately on ledger eviction or owner rotation',
  async windowMode => {
    const root = await realpath(await mkdtemp(join(tmpdir(), `dsh-evidence-window-${windowMode}-`)))
    roots.push(root)
    await writeFile(join(root, 'journal.txt'), `file1:${'a'.repeat(12_000)}END1`)
    await writeFile(join(root, 'other.txt'), `file2:${'b'.repeat(12_000)}END2`)
    const authority = {
      ownerVersion: 1,
      revoked: false,
      // manifestLimit=1 holds at most 1 row; manifestMaxBytes=900 holds header+footer (~515B) + 1 row (~240B) < 900B < 2 rows (~995B).
      ...(windowMode === 'manifest-limit' ? { evidenceManifestLimit: 1 } : { evidenceManifestMaxBytes: 900 }),
    }
    const adapter = new ScriptAdapter((_request, index) => {
      if (index === 0) return { name: 'read', args: { file_path: 'journal.txt' } }
      if (index === 2) return { name: 'read', args: { file_path: 'other.txt' } }
      return `Reply ${index}`
    })
    const fixture = await host(root, adapter, authority)
    let handle: AgentHandle | undefined
    try {
      handle = await fixture.ctx.agents.create({
        sessionId: SessionId(`evidence-window-${windowMode}`),
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'evidence-fixture', model: 'fixture' },
      })
      // Turn 1: reads journal.txt -> pruned -> runtime-context snapshot #1 carries row 1 (journal.txt).
      await prompt(handle, 'Read journal first.')
      expect(adapter.requests).toHaveLength(2)

      const dbRead1 = new DatabaseSync(join(root, 'memory.sqlite'), { readOnly: true })
      let ref1 = ''
      try {
        const rows = dbRead1.prepare('SELECT reference FROM memory_evidence_anchors ORDER BY observed_at ASC').all()
        expect(rows).toHaveLength(1)
        ref1 = String(rows[0]!.reference)
      } finally { dbRead1.close() }
      expect(JSON.stringify(adapter.requests[1]!.messages)).toContain(ref1)

      // Turn 2: reads other.txt and prunes it explicitly so row 2 (other.txt) displaces row 1 out of
      // the bounded current snapshot window while row 1 remains authorized in MemoryEvidenceLedger.
      fixture.ctx.on('agent/pre-step', ({ agent }, next) => {
        fixture.ctx.toolResultPruner.pruneSession(agent.session)
        return next()
      }, { prepend: true })
      await prompt(handle, 'Read other next.')
      expect(adapter.requests).toHaveLength(4)

      const dbRead2 = new DatabaseSync(join(root, 'memory.sqlite'), { readOnly: true })
      let ref2 = ''
      try {
        const rows = dbRead2.prepare('SELECT reference FROM memory_evidence_anchors ORDER BY observed_at ASC').all()
        expect(rows).toHaveLength(2)
        ref2 = String(rows[1]!.reference)
      } finally { dbRead2.close() }

      // Confirm row 1 was genuinely displaced from the current bounded snapshot (only ref2 appears in the latest snapshot).
      const latestRc = adapter.requests[3]!.messages
        .filter(m => m.source.kind === 'runtime-context')
        .at(-1)!
      const latestRcText = JSON.stringify(latestRc)
      expect(latestRcText).toContain(ref2)
      expect(latestRcText).not.toContain(ref1)

      // Critically: ZERO surfaceOp replace events against runtime-context (KV-cache prefix preserved!).
      const replaceRuntimeEvents = handle.agent.session.snapshotEvents().filter(
        ev => ev.type === 'user/message'
          && ev.data.source.kind === 'runtime-context'
          && ev.surfaceOp !== 'append',
      )
      expect(replaceRuntimeEvents).toHaveLength(0)

      // Turn 3: if row 1 is evicted/deleted from the ledger, its earlier snapshot MUST be stripped immediately
      // while row 2's snapshot remains intact.
      const dbWrite = new DatabaseSync(join(root, 'memory.sqlite'))
      try {
        dbWrite.prepare('DELETE FROM memory_evidence_anchors WHERE reference = ?').run(ref1)
      } finally { dbWrite.close() }
      await prompt(handle, 'Check after ledger eviction of displaced row.')
      expect(adapter.requests).toHaveLength(5)
      const afterEvictText = JSON.stringify(adapter.requests[4]!.messages)
      expect(afterEvictText).not.toContain(ref1)
      expect(afterEvictText).toContain(ref2)

      // Turn 4: owner rotation MUST strip remaining row 2 immediately too.
      authority.ownerVersion = 2
      await prompt(handle, 'Check after owner rotation.')
      expect(adapter.requests).toHaveLength(6)
      expect(JSON.stringify(adapter.requests[5]!.messages)).not.toContain(ref2)
    } finally {
      await handle?.dispose()
      await fixture.ctx.fiber.dispose()
    }
  },
)
