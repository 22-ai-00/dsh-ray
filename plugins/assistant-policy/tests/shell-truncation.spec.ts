import { Buffer } from 'node:buffer'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createInboxStub } from '@deepseek-ai/dsh-agent-loop-testkit'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { parseExitStatus, type CollectedOutput } from '@deepseek-ai/dsh-shell'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime, {
  defineTool,
  type ToolDefinition,
  type ToolExecutionResult,
  type ToolResult,
  type ToolResultView,
} from '@deepseek-ai/dsh-tools'
import { ToolExecutionPipeline } from '@deepseek-ai/dsh-tools/pipeline'
import { createDetachedTestSession, mountSystemPromptDeps } from './helpers/dsh-fixture.ts'
import { chmod, mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService } from '../src/service.ts'
import {
  DEFAULT_SHELL_TRUNCATION_HEAD_BYTES,
  DEFAULT_SHELL_TRUNCATION_TAIL_BYTES,
  createShellTruncationPostExecuteHandler,
  detectBinaryBuffer,
  readBoundedSpillFile,
  transformTruncatedShellValue,
  trimLeadingIncompleteUtf8,
  trimTrailingIncompleteUtf8,
} from '../src/shell-truncation.ts'

const temporaryRoots: string[] = []

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), prefix))
  temporaryRoots.push(dir)
  return dir
}

function makeAgent(cwd: string): Agent {
  const id = SessionId('session-shell-truncation')
  const session = createDetachedTestSession(id, [], {
    version: SESSION_FORMAT_VERSION,
    id,
    createdAt: 1,
    isSeeded: false,
    cwd,
    agentPreset: 'primary',
  })
  const inbox = createInboxStub()
  const ctx = new Context()
  return {
    id,
    options: { provider: 'test-provider', model: 'test-model' },
    model: { current: () => ({ provider: 'test-provider', model: 'test-model' }), select: () => {} },
    session,
    inbox,
    status: 'idle',
    ctx,
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

/** Mirror @deepseek-ai/dsh-tool-bash/src/render.ts & output.schema faithfully. */
function renderShellStream(output: CollectedOutput): string {
  if (!output.truncated) return output.text
  return `${output.text}\n[output truncated; full output: ${output.spillPath ?? '(unavailable)'}]`
}

interface ShellForegroundValue {
  kind: 'foreground'
  cwd: string
  exitCode: number | null
  signal: string | null
  timedOut: boolean
  aborted: boolean
  timeoutMs: number
  stdout: CollectedOutput
  stderr: CollectedOutput
}

function renderShellForeground(value: ShellForegroundValue): string {
  const out = renderShellStream(value.stdout)
  const err = renderShellStream(value.stderr)
  let body = out
  if (err.length > 0) {
    if (body.length > 0 && !body.endsWith('\n')) body += '\n'
    body += `[stderr]\n${err}`
  }
  if (body.length === 0) body = '(no output)'
  const markers: string[] = []
  if (value.timedOut) markers.push(`[timed out after ${value.timeoutMs}ms]`)
  if (value.signal !== null) markers.push(`[killed by signal: ${value.signal}]`)
  else if (value.exitCode !== 0) markers.push(`[exit code: ${value.exitCode}]`)
  if (markers.length === 0) return body
  if (!body.endsWith('\n')) body += '\n'
  return body + markers.join('\n')
}

function createHostStyleShellTool(
  name: 'bash' | 'pwsh',
  handler: () => Promise<ShellForegroundValue | { kind: 'background'; jobId: string; cwd: string }>,
  options: { finalizeContent?: ToolDefinition['finalizeContent'] } = {},
): ToolDefinition {
  return defineTool({
    name,
    description: `${name} test fixture`,
    parameters: {
      command: { type: 'string', required: true },
    },
    output: {
      schema: {
        oneOf: [
          {
            type: 'object',
            additionalProperties: false,
            properties: {
              kind: { type: 'string', required: true, const: 'background' },
              jobId: { type: 'string', required: true },
              cwd: { type: 'string', required: true },
            },
          },
          {
            type: 'object',
            additionalProperties: false,
            properties: {
              kind: { type: 'string', required: true, const: 'foreground' },
              cwd: { type: 'string', required: true },
              exitCode: { required: true, oneOf: [{ type: 'integer' }, { type: 'null' }] },
              signal: { required: true, oneOf: [{ type: 'string' }, { type: 'null' }] },
              timedOut: { type: 'boolean', required: true },
              aborted: { type: 'boolean', required: true },
              timeoutMs: { type: 'number', required: true },
              stdout: {
                type: 'object',
                additionalProperties: false,
                required: true,
                properties: {
                  text: { type: 'string', required: true },
                  truncated: { type: 'boolean', required: true },
                  spillPath: { type: 'string' },
                },
              },
              stderr: {
                type: 'object',
                additionalProperties: false,
                required: true,
                properties: {
                  text: { type: 'string', required: true },
                  truncated: { type: 'boolean', required: true },
                  spillPath: { type: 'string' },
                },
              },
            },
          },
        ],
      },
      render: (_args, value) => {
        const typed = value as ShellForegroundValue | { kind: 'background'; jobId: string; cwd: string }
        return [{
          type: 'text',
          text: typed.kind === 'background'
            ? `started background job ${typed.jobId}`
            : renderShellForeground(typed),
        }]
      },
      presentationMeta: (_args, value) => ({ cwd: (value as { cwd: string }).cwd }),
    },
    execute: () => handler(),
    ...(options.finalizeContent !== undefined ? { finalizeContent: options.finalizeContent } : {}),
    presentResult: (_args, result: ToolResult): ToolResultView | undefined => {
      const block = result.content[0]
      if (block === undefined || block.type !== 'text') return undefined
      const { body, ...exit } = parseExitStatus(block.text)
      return { card: 'terminal', output: body, ...exit }
    },
  })
}

async function createPipelineHarness(workspace: string) {
  const policyDir = await makeTempDir('assistant-policy-shell-trunc-')
  const ctx = new Context()
  const policy = new AssistantPolicyService(ctx, {
    databasePath: join(policyDir, 'policy.sqlite'),
    toolDefaultEffect: 'allow',
    rules: [],
  })
  await mountSystemPromptDeps(ctx)
  await ctx.plugin(SystemPrompt)
  await ctx.plugin(ToolRuntime)
  await ctx.plugin(NativeToolRegistry)
  const owner = makeAgent(workspace)
  ;(owner.session.append as unknown as (type: string, data: unknown) => unknown)('sandbox/mode', { mode: 'danger-full-access' })
  owner.session.append('approval/policy', { policy: 'never' })
  owner.session.append('assistant-policy/approval-reviewer', { reviewer: 'none' })
  return {
    ctx,
    policy,
    owner,
    dispose: () => ctx.fiber.restart(),
  }
}

afterEach(async () => {
  while (temporaryRoots.length > 0) {
    const dir = temporaryRoots.pop()
    if (dir !== undefined) {
      await rm(dir, { recursive: true, force: true })
    }
  }
})

describe('shell truncation UTF-8 and binary helpers', () => {
  test('trimTrailingIncompleteUtf8 strips cut 2-, 3-, and 4-byte UTF-8 sequences cleanly', () => {
    const samples = ['é', '文', '🚀'] as const
    for (const ch of samples) {
      const charBuf = Buffer.from(ch, 'utf8')
      const prefix = Buffer.from('ok:', 'utf8')
      for (let cut = 1; cut < charBuf.length; cut += 1) {
        const sliced = Buffer.concat([prefix, charBuf.subarray(0, cut)])
        const trimmed = trimTrailingIncompleteUtf8(sliced)
        expect(trimmed.toString('utf8')).toBe('ok:')
        expect(trimmed.toString('utf8')).not.toContain('\uFFFD')
      }
      const complete = Buffer.concat([prefix, charBuf])
      expect(trimTrailingIncompleteUtf8(complete).toString('utf8')).toBe(`ok:${ch}`)
    }
  })

  test('trimLeadingIncompleteUtf8 skips cut continuation bytes without corrupting valid text or hiding binary', () => {
    const emoji = Buffer.from('🚀', 'utf8')
    const suffix = Buffer.from(':tail', 'utf8')
    for (let offset = 1; offset < emoji.length; offset += 1) {
      const sliced = Buffer.concat([emoji.subarray(offset), suffix])
      const trimmed = trimLeadingIncompleteUtf8(sliced)
      expect(trimmed.toString('utf8')).toBe(':tail')
      expect(trimmed.toString('utf8')).not.toContain('\uFFFD')
    }

    const fourContinuations = Buffer.from([0x80, 0x80, 0x80, 0x80, 0x41])
    expect(trimLeadingIncompleteUtf8(fourContinuations)).toEqual(fourContinuations)
  })

  test('detectBinaryBuffer distinguishes NUL, control bytes, and non-UTF-8 payloads from ANSI text', () => {
    expect(detectBinaryBuffer(Buffer.from('hello\u0000world', 'utf8')).binary).toBe(true)
    expect(detectBinaryBuffer(Buffer.from([0x01, 0x02, 0x03, 0x04, 0x41])).binary).toBe(true)
    expect(detectBinaryBuffer(Buffer.from([0xff, 0xfe, 0xfd, 0xfc, 0x80, 0x81])).binary).toBe(true)
    expect(detectBinaryBuffer(Buffer.from('\x1b[32mPASS\x1b[0m\tline1\r\nline2\n', 'utf8')).binary).toBe(false)
  })

  test('readBoundedSpillFile handles bounded head+tail, small files, empty files, and unsafe paths', async () => {
    const dir = await makeTempDir('spill-read-unit-')
    const largePath = join(dir, 'large.log')
    const smallPath = join(dir, 'small.log')
    const emptyPath = join(dir, 'empty.log')
    const secretPath = join(dir, 'secret.txt')
    const symlinkPath = join(dir, 'link.log')
    const subDir = join(dir, 'subdir')

    await writeFile(largePath, `${'A'.repeat(200)}MIDDLE${'Z'.repeat(200)}`, 'utf8')
    await writeFile(smallPath, 'hello small', 'utf8')
    await writeFile(emptyPath, '', 'utf8')
    await writeFile(secretPath, 'SECRET_TARGET_SHOULD_NOT_BE_READ', 'utf8')
    await symlink(secretPath, symlinkPath)
    await mkdir(subDir)

    const large = await readBoundedSpillFile(largePath, { headBytes: 64, tailBytes: 64 })
    expect(large).toEqual({
      ok: true,
      kind: 'text',
      headText: 'A'.repeat(64),
      tailText: 'Z'.repeat(64),
      headBytes: 64,
      tailBytes: 64,
      omittedBytes: 278,
      totalBytes: 406,
      truncated: true,
    })

    const small = await readBoundedSpillFile(smallPath, { headBytes: 64, tailBytes: 64 })
    expect(small).toEqual({ ok: true, kind: 'text', text: 'hello small', totalBytes: 11, truncated: false })

    const empty = await readBoundedSpillFile(emptyPath, { headBytes: 64, tailBytes: 64 })
    expect(empty).toEqual({ ok: true, kind: 'text', text: '', totalBytes: 0, truncated: false })

    expect(await readBoundedSpillFile('relative/path.log')).toEqual({ ok: false, reason: 'invalid-path' })
    expect(await readBoundedSpillFile('/tmp/bad\0path')).toEqual({ ok: false, reason: 'invalid-path' })
    expect(await readBoundedSpillFile(join(dir, 'missing.log'))).toEqual({ ok: false, reason: 'unreadable' })
    expect(await readBoundedSpillFile(symlinkPath)).toEqual({ ok: false, reason: 'symlink' })
    expect(await readBoundedSpillFile(subDir)).toEqual({ ok: false, reason: 'not-regular-file' })

    if (process.platform === 'linux' && process.getuid?.() !== 0) {
      const unreadable = join(dir, 'chmod0.log')
      await writeFile(unreadable, 'hidden', 'utf8')
      await chmod(unreadable, 0o000)
      expect(await readBoundedSpillFile(unreadable)).toEqual({ ok: false, reason: 'unreadable' })
      await chmod(unreadable, 0o600)
    }
  })
})

describe('ToolExecutionPipeline + AssistantPolicyService shell truncation integration', () => {
  test('leaves truncated === false shell results untouched', async () => {
    const workspace = await makeTempDir('ws-untruncated-')
    const harness = await createPipelineHarness(workspace)
    try {
      harness.ctx.tools.register(createHostStyleShellTool('bash', async () => ({
        kind: 'foreground',
        cwd: workspace,
        exitCode: 0,
        signal: null,
        timedOut: false,
        aborted: false,
        timeoutMs: 10_000,
        stdout: { text: 'normal output line\n', truncated: false },
        stderr: { text: '', truncated: false },
      })))

      const pipeline = new ToolExecutionPipeline(harness.ctx, { get: (name, scope) => harness.ctx.tools.get(name, scope) })
      const prepared = await pipeline.prepare({
        callId: ToolCallId('call-untruncated'),
        name: 'bash',
        arguments: { command: 'echo ok' },
        agent: harness.owner,
        signal: new AbortController().signal,
      })
      expect(prepared.kind).toBe('dispatch')
      if (prepared.kind !== 'dispatch') throw new Error('expected dispatch')
      const dispatched = await pipeline.dispatch(prepared.exec)
      const final = await pipeline.complete(prepared.exec, dispatched)

      expect(final.isError).toBe(false)
      if (final.isError) throw new Error('unexpected error')
      expect((final.value as unknown as ShellForegroundValue).stdout.text).toBe('normal output line\n')
      expect(final.content).toEqual([{ type: 'text', text: 'normal output line\n' }])
    } finally {
      await harness.dispose()
    }
  })

  test.each(['bash', 'pwsh'] as const)(
    'replaces truncated === true %s spillPath with bounded head+tail+spillPath consistently across value and content',
    async (toolName) => {
      const workspace = await makeTempDir(`ws-${toolName}-trunc-`)
      const spillDir = await makeTempDir(`spill-${toolName}-`)
      const spillPath = join(spillDir, `${toolName}-stdout.log`)
      const head = `HEAD_BEGIN\n${'H'.repeat(DEFAULT_SHELL_TRUNCATION_HEAD_BYTES + 500)}\n`
      const middle = `MIDDLE_OMITTED_${'M'.repeat(40_000)}_MIDDLE_END\n`
      const tail = `${'T'.repeat(DEFAULT_SHELL_TRUNCATION_TAIL_BYTES + 500)}\nTAIL_END`
      await writeFile(spillPath, head + middle + tail, 'utf8')

      const harness = await createPipelineHarness(workspace)
      try {
        const observedResults: ToolExecutionResult[] = []
        harness.ctx.on('tools/result', (_exec, result) => {
          observedResults.push(result)
        })
        harness.ctx.tools.register(createHostStyleShellTool(toolName, async () => ({
          kind: 'foreground',
          cwd: workspace,
          exitCode: 2,
          signal: null,
          timedOut: false,
          aborted: false,
          timeoutMs: 10_000,
          stdout: { text: tail.slice(-4_096), truncated: true, spillPath },
          stderr: { text: 'warn: trailing err\n', truncated: false },
        })))

        const pipeline = new ToolExecutionPipeline(harness.ctx, { get: (name, scope) => harness.ctx.tools.get(name, scope) })
        const prepared = await pipeline.prepare({
          callId: ToolCallId(`call-${toolName}-trunc`),
          name: toolName,
          arguments: { command: 'generate-lots' },
          agent: harness.owner,
          signal: new AbortController().signal,
        })
        if (prepared.kind !== 'dispatch') throw new Error('expected dispatch')
        const dispatched = await pipeline.dispatch(prepared.exec)
        const final = await pipeline.complete(prepared.exec, dispatched)

        expect(final.isError).toBe(false)
        if (final.isError) throw new Error('unexpected error')
        const value = final.value as unknown as ShellForegroundValue
        expect(value.stdout.truncated).toBe(true)
        expect(value.stdout.spillPath).toBe(spillPath)
        expect(value.stdout.text).toContain('HEAD_BEGIN')
        expect(value.stdout.text).toContain('TAIL_END')
        expect(value.stdout.text).toContain(spillPath)
        expect(value.stdout.text).toContain('bytes omitted')
        expect(value.stdout.text).not.toContain('MIDDLE_OMITTED')

        expect(final.content).toHaveLength(1)
        const rendered = final.content[0]?.type === 'text' ? final.content[0].text : ''
        expect(rendered).toContain(value.stdout.text)
        expect(rendered).toContain(`[output truncated; full output: ${spillPath}]`)
        expect(rendered).toContain('[stderr]\nwarn: trailing err')
        expect(rendered).toContain('[exit code: 2]')
        expect(parseExitStatus(rendered)).toMatchObject({ exitCode: 2 })

        expect(observedResults).toHaveLength(1)
        expect(observedResults[0]).toEqual(final)
      } finally {
        await harness.dispose()
      }
    },
  )

  test('decodes multi-byte UTF-8 boundaries safely across head and tail cuts without U+FFFD', async () => {
    const workspace = await makeTempDir('ws-utf8-boundary-')
    const spillDir = await makeTempDir('spill-utf8-')
    const spillPath = join(spillDir, 'utf8.log')

    // Align 3-byte ('文') and 4-byte ('🚀') characters directly across 16 KiB and tail-32 KiB cuts.
    const headBase = `${'a'.repeat(DEFAULT_SHELL_TRUNCATION_HEAD_BYTES - 1)}文`
    const middle = 'x'.repeat(20_000)
    const tailPrefix = `b🚀${'c'.repeat(DEFAULT_SHELL_TRUNCATION_TAIL_BYTES - 2)}`
    const full = `${headBase}${middle}${tailPrefix}`
    await writeFile(spillPath, full, 'utf8')

    const harness = await createPipelineHarness(workspace)
    try {
      harness.ctx.tools.register(createHostStyleShellTool('bash', async () => ({
        kind: 'foreground',
        cwd: workspace,
        exitCode: 0,
        signal: null,
        timedOut: false,
        aborted: false,
        timeoutMs: 10_000,
        stdout: { text: 'tail-only', truncated: true, spillPath },
        stderr: { text: '', truncated: false },
      })))

      const pipeline = new ToolExecutionPipeline(harness.ctx, { get: (name, scope) => harness.ctx.tools.get(name, scope) })
      const prepared = await pipeline.prepare({
        callId: ToolCallId('call-utf8'),
        name: 'bash',
        arguments: { command: 'cat utf8.log' },
        agent: harness.owner,
        signal: new AbortController().signal,
      })
      if (prepared.kind !== 'dispatch') throw new Error('expected dispatch')
      const final = await pipeline.complete(prepared.exec, await pipeline.dispatch(prepared.exec))

      expect(final.isError).toBe(false)
      if (final.isError) throw new Error('unexpected error')
      const value = final.value as unknown as ShellForegroundValue
      const rendered = final.content[0]?.type === 'text' ? final.content[0].text : ''

      expect(value.stdout.text).not.toContain('\uFFFD')
      expect(rendered).not.toContain('\uFFFD')
      expect(value.stdout.text.startsWith('a'.repeat(100))).toBe(true)
      expect(value.stdout.text.endsWith('c'.repeat(100))).toBe(true)
      expect(value.stdout.text).toContain(spillPath)
    } finally {
      await harness.dispose()
    }
  })

  test('detects binary spillPath (NUL and non-UTF-8 bytes) and emits safe bounded summary in both value and content', async () => {
    const workspace = await makeTempDir('ws-binary-')
    const spillDir = await makeTempDir('spill-binary-')
    const spillPath = join(spillDir, 'binary.bin')
    const payload = Buffer.concat([
      Buffer.from('ELF_HEADER_PREFIX'),
      Buffer.from([0x00, 0x01, 0x02, 0x03, 0xff, 0xfe]),
      Buffer.alloc(70_000, 0x00),
    ])
    await writeFile(spillPath, payload)

    const harness = await createPipelineHarness(workspace)
    try {
      harness.ctx.tools.register(createHostStyleShellTool('bash', async () => ({
        kind: 'foreground',
        cwd: workspace,
        exitCode: 0,
        signal: null,
        timedOut: false,
        aborted: false,
        timeoutMs: 10_000,
        stdout: { text: payload.subarray(-1024).toString('utf8'), truncated: true, spillPath },
        stderr: { text: '', truncated: false },
      })))

      const pipeline = new ToolExecutionPipeline(harness.ctx, { get: (name, scope) => harness.ctx.tools.get(name, scope) })
      const prepared = await pipeline.prepare({
        callId: ToolCallId('call-binary'),
        name: 'bash',
        arguments: { command: 'cat binary.bin' },
        agent: harness.owner,
        signal: new AbortController().signal,
      })
      if (prepared.kind !== 'dispatch') throw new Error('expected dispatch')
      const final = await pipeline.complete(prepared.exec, await pipeline.dispatch(prepared.exec))

      expect(final.isError).toBe(false)
      if (final.isError) throw new Error('unexpected error')
      const value = final.value as unknown as ShellForegroundValue
      const rendered = final.content[0]?.type === 'text' ? final.content[0].text : ''

      expect(value.stdout.text.toLowerCase()).toContain('binary output omitted')
      expect(value.stdout.text).toContain(String(payload.length))
      expect(value.stdout.text).toContain(spillPath)
      expect(value.stdout.text).not.toContain('\u0000')

      expect(rendered).toContain(value.stdout.text)
      expect(rendered).not.toContain('\u0000')
    } finally {
      await harness.dispose()
    }
  })

  test('fails safe on missing or symlinked spillPath without leaking symlink target or breaking output', async () => {
    const workspace = await makeTempDir('ws-symlink-safe-')
    const spillDir = await makeTempDir('spill-symlink-')
    const secretFile = join(spillDir, 'secret-target.txt')
    const symlinkSpill = join(spillDir, 'evil-spill.log')
    const missingSpill = join(spillDir, 'does-not-exist.log')
    await writeFile(secretFile, 'SUPER_SECRET_CREDENTIAL_MATERIAL', 'utf8')
    await symlink(secretFile, symlinkSpill)

    const harness = await createPipelineHarness(workspace)
    try {
      let currentSpill = symlinkSpill
      harness.ctx.tools.register(createHostStyleShellTool('bash', async () => ({
        kind: 'foreground',
        cwd: workspace,
        exitCode: 0,
        signal: null,
        timedOut: false,
        aborted: false,
        timeoutMs: 10_000,
        stdout: { text: 'safe-in-memory-tail\n', truncated: true, spillPath: currentSpill },
        stderr: { text: '', truncated: false },
      })))

      const pipeline = new ToolExecutionPipeline(harness.ctx, { get: (name, scope) => harness.ctx.tools.get(name, scope) })
      const prep1 = await pipeline.prepare({
        callId: ToolCallId('call-symlink'),
        name: 'bash',
        arguments: { command: 'cmd' },
        agent: harness.owner,
        signal: new AbortController().signal,
      })
      if (prep1.kind !== 'dispatch') throw new Error('expected dispatch')
      const res1 = await pipeline.complete(prep1.exec, await pipeline.dispatch(prep1.exec))
      expect(res1.isError).toBe(false)
      if (res1.isError) throw new Error('unexpected error')
      expect((res1.value as unknown as ShellForegroundValue).stdout.text).toBe('safe-in-memory-tail\n')
      expect(JSON.stringify(res1)).not.toContain('SUPER_SECRET_CREDENTIAL_MATERIAL')

      currentSpill = missingSpill
      const prep2 = await pipeline.prepare({
        callId: ToolCallId('call-missing'),
        name: 'bash',
        arguments: { command: 'cmd' },
        agent: harness.owner,
        signal: new AbortController().signal,
      })
      if (prep2.kind !== 'dispatch') throw new Error('expected dispatch')
      const res2 = await pipeline.complete(prep2.exec, await pipeline.dispatch(prep2.exec))
      expect(res2.isError).toBe(false)
      if (res2.isError) throw new Error('unexpected error')
      expect((res2.value as unknown as ShellForegroundValue).stdout.text).toBe('safe-in-memory-tail\n')
    } finally {
      await harness.dispose()
    }
  })

  test('ignores non-shell tools, background handles, stderr-only truncation, and preserves finalizeContent / downstream decisions', async () => {
    const workspace = await makeTempDir('ws-interactions-')
    const spillDir = await makeTempDir('spill-interactions-')
    const stderrSpill = join(spillDir, 'stderr.log')
    const headErr = `ERR_HEAD\n${'e'.repeat(DEFAULT_SHELL_TRUNCATION_HEAD_BYTES + 200)}\n`
    const midErr = `ERR_MIDDLE_${'m'.repeat(20_000)}\n`
    const tailErr = `${'z'.repeat(DEFAULT_SHELL_TRUNCATION_TAIL_BYTES + 200)}\nERR_TAIL`
    await writeFile(stderrSpill, headErr + midErr + tailErr, 'utf8')

    const harness = await createPipelineHarness(workspace)
    try {
      let finalizeObservedValueText = ''
      let finalizeObservedContentText = ''
      harness.ctx.tools.register(createHostStyleShellTool(
        'bash',
        async () => ({
          kind: 'foreground',
          cwd: workspace,
          exitCode: 1,
          signal: null,
          timedOut: false,
          aborted: false,
          timeoutMs: 10_000,
          stdout: { text: 'ok-out\n', truncated: false },
          stderr: { text: 'err-tail-only', truncated: true, spillPath: stderrSpill },
        }),
        {
          finalizeContent: (_exec, result) => {
            if (!result.isError) {
              finalizeObservedValueText = (result.value as unknown as ShellForegroundValue).stderr.text
              finalizeObservedContentText = result.content[0]?.type === 'text' ? result.content[0].text : ''
            }
            return undefined
          },
        },
      ))

      harness.ctx.tools.register(defineTool({
        name: 'custom_non_shell',
        description: 'non-shell fixture',
        parameters: {},
        output: {
          schema: {
            type: 'object',
            additionalProperties: false,
            properties: {
              stdout: {
                type: 'object',
                additionalProperties: false,
                required: true,
                properties: {
                  text: { type: 'string', required: true },
                  truncated: { type: 'boolean', required: true },
                  spillPath: { type: 'string' },
                },
              },
            },
          },
          render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
        },
        execute: async () => ({ stdout: { text: 'keep-raw', truncated: true, spillPath: stderrSpill } }),
      }))

      const pipeline = new ToolExecutionPipeline(harness.ctx, { get: (name, scope) => harness.ctx.tools.get(name, scope) })

      // 1. stderr truncation + finalizeContent sees already-updated value & content
      const prepBash = await pipeline.prepare({
        callId: ToolCallId('call-stderr-finalize'),
        name: 'bash',
        arguments: { command: 'err' },
        agent: harness.owner,
        signal: new AbortController().signal,
      })
      if (prepBash.kind !== 'dispatch') throw new Error('expected dispatch')
      const resBash = await pipeline.complete(prepBash.exec, await pipeline.dispatch(prepBash.exec))
      expect(resBash.isError).toBe(false)
      if (resBash.isError) throw new Error('unexpected error')
      const valBash = resBash.value as unknown as ShellForegroundValue
      expect(valBash.stderr.text).toContain('ERR_HEAD')
      expect(valBash.stderr.text).toContain('ERR_TAIL')
      expect(valBash.stderr.text).not.toContain('ERR_MIDDLE_')
      expect(finalizeObservedValueText).toBe(valBash.stderr.text)
      expect(finalizeObservedContentText).toContain(valBash.stderr.text)

      // 2. Non-shell tool untouched
      const prepOther = await pipeline.prepare({
        callId: ToolCallId('call-non-shell'),
        name: 'custom_non_shell',
        arguments: {},
        agent: harness.owner,
        signal: new AbortController().signal,
      })
      if (prepOther.kind !== 'dispatch') throw new Error('expected dispatch')
      const resOther = await pipeline.complete(prepOther.exec, await pipeline.dispatch(prepOther.exec))
      expect(resOther.isError).toBe(false)
      if (resOther.isError) throw new Error('unexpected error')
      expect((resOther.value as { stdout: { text: string } }).stdout.text).toBe('keep-raw')

      // 3. Downstream explicit content override does NOT trigger pipeline.ts:509 TypeError
      const removeOverride = harness.ctx.on('tools/post-execute', async (_exec, _res, _next) => ({
        kind: 'accept',
        content: [{ type: 'text', text: 'downstream-explicit-content' }],
      }))
      try {
        const prepOverride = await pipeline.prepare({
          callId: ToolCallId('call-override'),
          name: 'bash',
          arguments: { command: 'err' },
          agent: harness.owner,
          signal: new AbortController().signal,
        })
        if (prepOverride.kind !== 'dispatch') throw new Error('expected dispatch')
        const resOverride = await pipeline.complete(prepOverride.exec, await pipeline.dispatch(prepOverride.exec))
        expect(resOverride.isError).toBe(false)
        expect(resOverride.content).toEqual([{ type: 'text', text: 'downstream-explicit-content' }])
      } finally {
        removeOverride()
      }

      // 4. Downstream block decision is preserved
      const removeBlock = harness.ctx.on('tools/post-execute', async () => ({
        kind: 'block',
        feedback: [{ type: 'text', text: 'blocked by downstream policy' }],
      }))
      try {
        const prepBlock = await pipeline.prepare({
          callId: ToolCallId('call-block'),
          name: 'bash',
          arguments: { command: 'err' },
          agent: harness.owner,
          signal: new AbortController().signal,
        })
        if (prepBlock.kind !== 'dispatch') throw new Error('expected dispatch')
        const resBlock = await pipeline.complete(prepBlock.exec, await pipeline.dispatch(prepBlock.exec))
        expect(resBlock.isError).toBe(true)
        expect(resBlock.content).toEqual([{ type: 'text', text: 'blocked by downstream policy' }])
      } finally {
        removeBlock()
      }
    } finally {
      await harness.dispose()
    }
  })

  test('handles direct handler invocation and missing spillPath with binary in-memory text safely', async () => {
    const handler = createShellTruncationPostExecuteHandler({ headBytes: 16, tailBytes: 16 })
    const result = await handler(
      {
        callId: ToolCallId('direct-1'),
        rootCallId: ToolCallId('direct-1'),
        name: 'bash',
        arguments: { command: 'echo' },
        signal: new AbortController().signal,
        token: Symbol('tok') as never,
      },
      {
        isError: false,
        value: {
          kind: 'foreground',
          stdout: { text: 'abc\u0000def', truncated: true },
          stderr: { text: '', truncated: false },
        },
        content: [{ type: 'text', text: 'abc\u0000def' }],
      },
      async () => ({ kind: 'accept' }),
    )
    expect(result.kind).toBe('accept')
    if (result.kind !== 'accept' || !('value' in result) || result.value === undefined) {
      throw new Error('expected replacement value')
    }
    const transformed = result.value as { stdout: { text: string } }
    expect(transformed.stdout.text.toLowerCase()).toContain('binary output omitted')
    expect(transformed.stdout.text).not.toContain('\u0000')

    const untouched = await transformTruncatedShellValue({ kind: 'promoted', jobId: 'j1', cwd: '/ws', timeoutMs: 1, output: 'hi' })
    expect(untouched.changed).toBe(false)
  })
})
