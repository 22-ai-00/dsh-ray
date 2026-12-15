import { Buffer } from 'node:buffer'
import { existsSync } from 'node:fs'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, it } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { SessionProjectionRegistry } from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import {
  ShellExecutor,
  parseExitStatus,
  type CollectedOutput,
  type ShellExecRequest,
  type ShellExecSpec,
  type ShellExecution,
  type ShellRunResult,
} from '@deepseek-ai/dsh-shell'
import SystemPrompt from '../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-system-prompt/lib/index.js'
import * as NativeToolRegistry from '../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-tool-registry-native/lib/index.js'
import ToolRuntime, { defineTool } from '../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-tools/lib/index.js'
import { ToolExecutionPipeline } from '../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-tools/lib/pipeline.js'
import {
  AssistantPolicyService,
  DEFAULT_SHELL_TRUNCATION_HEAD_BYTES,
  DEFAULT_SHELL_TRUNCATION_TAIL_BYTES,
} from '@dsh-ray/assistant-policy'
import { formatToolResultPreview } from '../plugins/owner-console/src/process-trace.ts'
import { formatProgressToolResult } from '../plugins/lark-channel/src/progress-format.ts'

const temporaryRoots: string[] = []

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), prefix))
  temporaryRoots.push(dir)
  return dir
}

function makeAgent(cwd: string): Agent {
  const id = SessionId('session-fh4b-integration')
  const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: 1,
      isSeeded: false,
      cwd,
      agentPreset: 'primary',
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })
  return {
    id,
    options: { provider: 'test-provider', model: 'test-model' },
    model: { current: () => ({ provider: 'test-provider', model: 'test-model' }), select: () => {} },
    session,
    inbox: createInboxStub(),
    status: 'idle',
    ctx: new Context(),
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

async function tryLoadInstalledShellToolPlugin(pkg: '@deepseek-ai/dsh-tool-bash' | '@deepseek-ai/dsh-tool-pwsh') {
  const candidates = [
    process.env['DSH_SEALED_REAL_DSH_PACKAGE'],
    '/data00/home/jiataorui/.npm-global/lib/node_modules/@deepseek-ai/dsh/package.json',
  ].filter((p): p is string => typeof p === 'string' && p.length > 0 && existsSync(p))

  let dshPkgPath = candidates[0]
  if (dshPkgPath === undefined) {
    try {
      dshPkgPath = createRequire(import.meta.url).resolve('@deepseek-ai/dsh/package.json')
    } catch {
      return undefined
    }
  }
  try {
    const req = createRequire(dshPkgPath)
    const entry = req.resolve(pkg)
    return await import(pathToFileURL(entry).href) as {
      name: string
      inject: string[]
      apply: (ctx: Context, config?: Record<string, unknown>) => void
    }
  } catch {
    return undefined
  }
}

afterEach(async () => {
  while (temporaryRoots.length > 0) {
    const dir = temporaryRoots.pop()
    if (dir !== undefined) await rm(dir, { recursive: true, force: true })
  }
})

describe('FH4b shell truncation cross-package integration', () => {
  it('keeps content, result.value, owner-console preview, and lark-channel progress consistent for truncated text and binary spill outputs', async () => {
    const workspace = await makeTempDir('fh4b-ws-')
    const policyDir = await makeTempDir('fh4b-policy-')
    const spillDir = await makeTempDir('fh4b-spill-')

    const textSpill = join(spillDir, 'stdout-text.log')
    const head = `FIRST_LINE_OK\n${'H'.repeat(DEFAULT_SHELL_TRUNCATION_HEAD_BYTES + 128)}\n`
    const middle = `MIDDLE_SKIP_${'X'.repeat(24_000)}\n`
    const tail = `${'T'.repeat(DEFAULT_SHELL_TRUNCATION_TAIL_BYTES + 128)}\nLAST_LINE_OK`
    await writeFile(textSpill, head + middle + tail, 'utf8')

    const binSpill = join(spillDir, 'stdout-bin.log')
    await writeFile(binSpill, Buffer.concat([Buffer.from('PNG'), Buffer.from([0x00, 0x01, 0xff]), Buffer.alloc(70_000, 0x00)]))

    const ctx = new Context()
    new AssistantPolicyService(ctx, {
      databasePath: join(policyDir, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      rules: [],
    })
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    let mode: 'text' | 'binary' = 'text'
    ctx.tools.register(defineTool({
      name: 'bash',
      description: 'Host bash schema mirror',
      parameters: { command: { type: 'string', required: true } },
      output: {
        schema: {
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
        render: (_args, value) => {
          const v = value as { exitCode: number | null; stdout: CollectedOutput; stderr: CollectedOutput }
          const out = v.stdout.truncated ? `${v.stdout.text}\n[output truncated; full output: ${v.stdout.spillPath ?? '(unavailable)'}]` : v.stdout.text
          const suffix = v.exitCode !== null && v.exitCode !== 0 ? `\n[exit code: ${v.exitCode}]` : ''
          return [{ type: 'text', text: `${out}${suffix}` }]
        },
        presentationMeta: (_args, value) => ({ cwd: (value as { cwd: string }).cwd }),
      },
      execute: async () => ({
        kind: 'foreground',
        cwd: workspace,
        exitCode: mode === 'text' ? 1 : 0,
        signal: null,
        timedOut: false,
        aborted: false,
        timeoutMs: 10_000,
        stdout: mode === 'text'
          ? { text: 'tail-before-hook', truncated: true, spillPath: textSpill }
          : { text: 'raw\u0000bin', truncated: true, spillPath: binSpill },
        stderr: { text: '', truncated: false },
      }),
    }))

    const owner = makeAgent(workspace)
    ;(owner.session.append as unknown as (type: string, data: unknown) => unknown)('sandbox/mode', { mode: 'danger-full-access' })
    owner.session.append('approval/policy', { policy: 'never' })
    owner.session.append('assistant-policy/approval-reviewer', { reviewer: 'none' })
    const pipeline = new ToolExecutionPipeline(ctx, { get: (n, s) => ctx.tools.get(n, s) })

    try {
      const prepText = await pipeline.prepare({
        callId: ToolCallId('fh4b-text'),
        name: 'bash',
        arguments: { command: 'echo text' },
        agent: owner,
        signal: new AbortController().signal,
      })
      if (prepText.kind !== 'dispatch') throw new Error('expected dispatch')
      const resText = await pipeline.complete(prepText.exec, await pipeline.dispatch(prepText.exec))
      expect(resText.isError).toBe(false)
      if (resText.isError) throw new Error('unexpected error')

      const textValue = resText.value as { stdout: CollectedOutput }
      const renderedText = resText.content[0]?.type === 'text' ? resText.content[0].text : ''
      expect(textValue.stdout.text).toContain('FIRST_LINE_OK')
      expect(textValue.stdout.text).toContain('LAST_LINE_OK')
      expect(textValue.stdout.text).not.toContain('MIDDLE_SKIP_')
      expect(renderedText).toContain(textValue.stdout.text)
      expect(parseExitStatus(renderedText)).toMatchObject({ exitCode: 1 })

      const consolePreview = formatToolResultPreview('bash', resText.content, undefined)
      expect(consolePreview).toContain('FIRST_LINE_OK')
      const larkPreview = formatProgressToolResult('bash', renderedText, false)
      expect(larkPreview).toContain('FIRST_LINE_OK')

      mode = 'binary'
      const prepBin = await pipeline.prepare({
        callId: ToolCallId('fh4b-bin'),
        name: 'bash',
        arguments: { command: 'cat bin' },
        agent: owner,
        signal: new AbortController().signal,
      })
      if (prepBin.kind !== 'dispatch') throw new Error('expected dispatch')
      const resBin = await pipeline.complete(prepBin.exec, await pipeline.dispatch(prepBin.exec))
      expect(resBin.isError).toBe(false)
      if (resBin.isError) throw new Error('unexpected error')

      const binValue = resBin.value as { stdout: CollectedOutput }
      const renderedBin = resBin.content[0]?.type === 'text' ? resBin.content[0].text : ''
      expect(binValue.stdout.text.toLowerCase()).toContain('binary output omitted')
      expect(binValue.stdout.text).toContain(binSpill)
      expect(renderedBin).toContain(binValue.stdout.text)
      expect(renderedBin).not.toContain('\u0000')

      expect(formatToolResultPreview('bash', resBin.content, undefined).toLowerCase()).toContain('binary output omitted')
      expect(formatProgressToolResult('bash', renderedBin, false).toLowerCase()).toContain('binary output omitted')
    } finally {
      await ctx.fiber.restart()
    }
  })

  it('reconciles with the real installed Host @deepseek-ai/dsh-tool-bash plugin when available', async () => {
    const bashPlugin = await tryLoadInstalledShellToolPlugin('@deepseek-ai/dsh-tool-bash')
    if (bashPlugin === undefined) return

    const workspace = await makeTempDir('fh4b-real-host-ws-')
    const policyDir = await makeTempDir('fh4b-real-host-policy-')
    const spillDir = await makeTempDir('fh4b-real-host-spill-')
    const spillPath = join(spillDir, 'host-bash.log')
    const head = `REAL_HOST_HEAD\n${'a'.repeat(DEFAULT_SHELL_TRUNCATION_HEAD_BYTES + 64)}\n`
    const middle = `REAL_HOST_MID_${'b'.repeat(16_000)}\n`
    const tail = `${'c'.repeat(DEFAULT_SHELL_TRUNCATION_TAIL_BYTES + 64)}\nREAL_HOST_TAIL`
    await writeFile(spillPath, head + middle + tail, 'utf8')

    const ctx = new Context()
    new AssistantPolicyService(ctx, {
      databasePath: join(policyDir, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      rules: [],
    })
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    class StubShell extends ShellExecutor {
      resolve(request: ShellExecRequest): ShellExecSpec {
        return {
          command: request.command,
          workdir: request.workdir ?? workspace,
          timeoutMs: request.timeoutMs ?? 10_000,
          onExpiry: request.onExpiry ?? 'kill',
          stdoutMaxBytes: request.stdoutMaxBytes ?? 64_000,
          sandboxPolicy: request.sandboxPolicy,
        }
      }
      async execute(): Promise<ShellExecution> {
        const runResult: ShellRunResult = {
          exitCode: 0,
          signal: null,
          timedOut: false,
          aborted: false,
          timeoutMs: 10_000,
          stdout: { text: 'stub-tail', truncated: true, spillPath },
          stderr: { text: '', truncated: false },
        }
        return {
          status: 'completed',
          exitCode: 0,
          signal: null,
          done: Promise.resolve(),
          readOutput: () => ({ delta: '', lossy: false }),
          observed: {
            stdout: { readFrom: (fromByte: number) => ({ text: '', nextOffset: fromByte, lossy: false }) },
            stderr: { readFrom: (fromByte: number) => ({ text: '', nextOffset: fromByte, lossy: false }) },
          },
          kill: () => false,
          result: () => Promise.resolve(runResult),
        }
      }
    }

    new StubShell(ctx)
    ctx.provide('shellEnv', { collect: () => ({}) } as never)
    ctx.provide('workingDirectory', { ensure: async () => workspace } as never)
    await ctx.plugin(bashPlugin, { enableRunInBackground: false })

    const owner = makeAgent(workspace)
    ;(owner.session.append as unknown as (type: string, data: unknown) => unknown)('sandbox/mode', { mode: 'danger-full-access' })
    owner.session.append('approval/policy', { policy: 'never' })
    owner.session.append('assistant-policy/approval-reviewer', { reviewer: 'none' })
    const pipeline = new ToolExecutionPipeline(ctx, { get: (n, s) => ctx.tools.get(n, s) })

    try {
      const prepared = await pipeline.prepare({
        callId: ToolCallId('real-host-bash-1'),
        name: 'bash',
        arguments: { description: 'Run truncated echo command', command: 'echo long' },
        agent: owner,
        signal: new AbortController().signal,
      })
      if (prepared.kind !== 'dispatch') throw new Error('expected dispatch')
      const final = await pipeline.complete(prepared.exec, await pipeline.dispatch(prepared.exec))
      expect(final.isError).toBe(false)
      if (final.isError) throw new Error('unexpected error')

      const val = final.value as { kind: string; stdout: CollectedOutput }
      expect(val.kind).toBe('foreground')
      expect(val.stdout.text).toContain('REAL_HOST_HEAD')
      expect(val.stdout.text).toContain('REAL_HOST_TAIL')
      expect(val.stdout.text).not.toContain('REAL_HOST_MID_')
      expect(val.stdout.text).toContain(spillPath)

      const rendered = final.content[0]?.type === 'text' ? final.content[0].text : ''
      expect(rendered).toContain(val.stdout.text)
      expect(rendered).toContain(`[output truncated; full output: ${spillPath}]`)

      const bashDef = ctx.tools.get('bash', owner)
      const view = bashDef?.presentResult?.(
        { description: 'Run truncated echo command', command: 'echo long' },
        final,
      )
      expect(view).toMatchObject({ card: 'terminal', exitCode: 0 })
    } finally {
      await ctx.fiber.restart()
    }
  })
})
