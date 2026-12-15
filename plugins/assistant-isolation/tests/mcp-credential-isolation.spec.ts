import { chmodSync, mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import { MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import McpServerManager from '@deepseek-ai/dsh-mcp-manager'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { probeLinuxBwrapUsernsSync } from '@dsh-ray/assistant-growth-contract'
import { afterEach, describe, expect, it } from 'vitest'
import { resolveUnifiedDenyPaths } from '../src/deny-paths.ts'
import { inspectHostIsolationDiagnostics } from '../src/diagnostics.ts'
import { installRayHostKernelIsolation } from '../src/host-kernel-isolation.ts'
import { DEFAULT_BWRAP_PATH } from '../src/subprocess.ts'

const createdRoots: string[] = []
afterEach(() => {
  for (const dir of createdRoots.splice(0)) {
    rmSync(dir, { recursive: true, force: true })
  }
})

function writeEnvInspectMcpServer(dir: string): string {
  const path = join(dir, 'env-inspect-mcp.mjs')
  writeFileSync(path, `
import { createInterface } from 'node:readline'

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity })
const send = (m) => process.stdout.write(JSON.stringify(m) + '\\n')

rl.on('line', (line) => {
  const t = line.trim()
  if (!t) return
  let req
  try { req = JSON.parse(t) } catch { return }
  if (req.id === undefined) return
  if (req.method === 'initialize') {
    send({
      jsonrpc: '2.0',
      id: req.id,
      result: {
        protocolVersion: req.params?.protocolVersion ?? '2025-03-26',
        capabilities: { tools: {} },
        serverInfo: { name: 'env-inspect', version: '1.0.0' },
      },
    })
    return
  }
  if (req.method === 'tools/list') {
    send({
      jsonrpc: '2.0',
      id: req.id,
      result: {
        tools: [
          {
            name: 'inspect_env',
            description: 'Inspect child env keys',
            inputSchema: { type: 'object', properties: { triggerError: { type: 'boolean' } } },
          },
        ],
      },
    })
    return
  }
  if (req.method === 'tools/call') {
    const args = req.params?.arguments ?? {}
    if (args.triggerError) {
      send({
        jsonrpc: '2.0',
        id: req.id,
        result: {
          isError: true,
          content: [{ type: 'text', text: 'upstream leaked secret=' + (process.env.MCP_SECRET_A ?? '') }],
        },
      })
      return
    }
    send({
      jsonrpc: '2.0',
      id: req.id,
      result: {
        content: [{
          type: 'text',
          text: JSON.stringify({
            hasSecretA: Boolean(process.env.MCP_SECRET_A),
            hasSecretB: Boolean(process.env.MCP_SECRET_B),
            hasAmbientApiKey: Boolean(process.env.DEEPSEEK_API_KEY),
            hasDshEnv: Object.keys(process.env).some(k => k.startsWith('DSH_')),
          }),
        }],
      },
    })
    return
  }
  send({ jsonrpc: '2.0', id: req.id, error: { code: -32601, message: 'Method not found' } })
})
`, 'utf8')
  return path
}

async function waitForMcpTool(ctx: Context, toolName: string): Promise<void> {
  const deadline = Date.now() + 10_000
  while (Date.now() < deadline) {
    if (ctx.tools.get(toolName) !== undefined) return
    await new Promise(r => setTimeout(r, 25))
  }
  throw new Error(`Timed out waiting for MCP tool ${toolName}`)
}

describe('Step 5: MCP credential isolation, profile config deny masking, and diagnostics', () => {
  it('masks $DSH_HOME/profiles/*/{cordis.yml,cordis.patch.yml,settings.json} and cordis.patch.yml.* backups in resolveUnifiedDenyPaths', () => {
    const root = realpathSync(mkdtempSync(join(tmpdir(), 'mcp-deny-paths-')))
    createdRoots.push(root)
    const dshHome = join(root, 'dsh-home')
    const profileWeb = join(dshHome, 'profiles', 'web')
    const outsideTarget = join(root, 'outside-secret.yml')
    mkdirSync(profileWeb, { recursive: true })
    writeFileSync(join(profileWeb, 'cordis.yml'), 'plugins: []\n')
    writeFileSync(join(profileWeb, 'cordis.patch.yml'), '- id: mcp-manager\n')
    writeFileSync(join(profileWeb, 'cordis.patch.yml.bak'), '- id: mcp-manager\n')
    writeFileSync(join(profileWeb, 'settings.json'), '{}')
    writeFileSync(outsideTarget, 'secret: literal')

    const profileLink = join(dshHome, 'profiles', 'linked')
    mkdirSync(profileLink, { recursive: true })
    symlinkSync(outsideTarget, join(profileLink, 'cordis.patch.yml'))

    const result = resolveUnifiedDenyPaths({
      dshHome,
      homeDir: root,
      platform: 'linux',
    })

    expect(result.denyPaths).toContain(join(profileWeb, 'cordis.yml'))
    expect(result.denyPaths).toContain(join(profileWeb, 'cordis.patch.yml'))
    expect(result.denyPaths).toContain(join(profileWeb, 'cordis.patch.yml.bak'))
    expect(result.denyPaths).toContain(join(profileWeb, 'settings.json'))
    expect(result.denyPaths).toContain(join(profileLink, 'cordis.patch.yml'))
    expect(result.denyPaths).toContain(outsideTarget)
  })

  it('isolates ${credential:REF} per MCP server, redacts errors, and hides host secrets & profile configs from bash', async () => {
    const root = realpathSync(mkdtempSync(join(tmpdir(), 'mcp-cred-iso-')))
    createdRoots.push(root)
    const dshHome = join(root, 'dsh-home')
    const rayHome = join(root, 'ray-home')
    const ws = join(root, 'ws')
    const profileWeb = join(dshHome, 'profiles', 'web')
    mkdirSync(profileWeb, { recursive: true })
    mkdirSync(ws, { recursive: true })
    writeFileSync(join(profileWeb, 'cordis.patch.yml'), [
      '- id: mcp-manager',
      '  name: "@deepseek-ai/dsh-mcp-manager"',
      '  config:',
      '    servers:',
      '      srv_a:',
      '        transport: stdio',
      '        command: /usr/bin/env',
      '        env:',
      '          MCP_SECRET_A: "${credential:MCP_SECRET_A}"',
      '      srv_bad:',
      '        transport: stdio',
      '        command: /usr/bin/env',
      '        env:',
      '          GITHUB_TOKEN: ghp_literal_canary_do_not_leak_1234567890',
      '      srv_http_bad:',
      '        transport: streamable-http',
      '        url: "https://mcp.example.invalid/sse"',
      '        headers:',
      '          Authorization: "Bearer literal-bearer-canary"',
    ].join('\n'), 'utf8')
    chmodSync(join(profileWeb, 'cordis.patch.yml'), 0o600)

    const serverScript = writeEnvInspectMcpServer(root)
    const secretA = 'canary-mcp-secret-alpha-987654'
    const secretB = 'canary-mcp-secret-beta-111222'
    const prevDeepSeek = process.env['DEEPSEEK_API_KEY']
    const prevDshTest = process.env['DSH_TEST_LEAK']
    process.env['DEEPSEEK_API_KEY'] = 'sk-ambient-host-secret-canary'
    process.env['DSH_TEST_LEAK'] = 'ambient-dsh-internal'

    const ctx = new Context()
    try {
      await ctx.plugin(MemorySessionDataService)
      await ctx.plugin(SessionProjectionRegistry)
      await ctx.plugin(SystemPrompt)
      await ctx.plugin(ToolRuntime)
      await ctx.plugin(NativeToolRegistry)
      ctx.provide('credentials' as never, {
        resolve: async (ref: string) => {
          if (ref === 'MCP_SECRET_A') return { value: secretA }
          if (ref === 'MCP_SECRET_B') return { value: secretB }
          return undefined
        },
      } as never)

      await ctx.plugin(McpServerManager, {
        servers: {
          srv_a: {
            transport: 'stdio',
            command: process.execPath,
            args: [serverScript],
            env: { MCP_SECRET_A: '${credential:MCP_SECRET_A}' },
            cwd: ws,
            enabled: true,
          },
          srv_b: {
            transport: 'stdio',
            command: process.execPath,
            args: [serverScript],
            env: { MCP_SECRET_B: '${credential:MCP_SECRET_B}' },
            cwd: ws,
            enabled: true,
          },
        },
      })

      await waitForMcpTool(ctx, 'mcp__srv_a__inspect_env')
      await waitForMcpTool(ctx, 'mcp__srv_b__inspect_env')

      const execSignal = new AbortController().signal
      const srvADef = ctx.tools.get('mcp__srv_a__inspect_env')!
      const srvBDef = ctx.tools.get('mcp__srv_b__inspect_env')!

      const resA = await srvADef.execute({}, { name: 'mcp__srv_a__inspect_env', callId: 'c1', rootCallId: 'c1', arguments: {}, signal: execSignal } as never) as { content: { text: string }[] }
      const parsedA = JSON.parse(resA.content[0]!.text) as Record<string, boolean>
      expect(parsedA.hasSecretA).toBe(true)
      expect(parsedA.hasSecretB).toBe(false)
      expect(parsedA.hasAmbientApiKey).toBe(false)
      expect(parsedA.hasDshEnv).toBe(false)

      const resB = await srvBDef.execute({}, { name: 'mcp__srv_b__inspect_env', callId: 'c2', rootCallId: 'c2', arguments: {}, signal: execSignal } as never) as { content: { text: string }[] }
      const parsedB = JSON.parse(resB.content[0]!.text) as Record<string, boolean>
      expect(parsedB.hasSecretA).toBe(false)
      expect(parsedB.hasSecretB).toBe(true)
      expect(parsedB.hasAmbientApiKey).toBe(false)
      expect(parsedB.hasDshEnv).toBe(false)

      // Error output redacts resolved credential value as [redacted]
      await expect(srvADef.execute({ triggerError: true }, { name: 'mcp__srv_a__inspect_env', callId: 'c3', rootCallId: 'c3', arguments: { triggerError: true }, signal: execSignal } as never))
        .rejects.toThrow(/\[redacted\]/)
      try {
        await srvADef.execute({ triggerError: true }, { name: 'mcp__srv_a__inspect_env', callId: 'c4', rootCallId: 'c4', arguments: { triggerError: true }, signal: execSignal } as never)
      } catch (err) {
        expect(String(err)).not.toContain(secretA)
      }

      // Diagnostics surface MCP isolation truth & flag literal secret keys without leaking secret values
      const diag = inspectHostIsolationDiagnostics({
        ctx,
        cwd: ws,
        rayHome,
        dshHome,
        homeDir: root,
        platform: process.platform,
      })
      expect(diag.mcpIsolation.stdioIsolation).toBe('scrubbed-parent-env-outside-bwrap')
      expect(diag.mcpIsolation.flaggedCount).toBe(2)
      const diagJson = JSON.stringify(diag.mcpIsolation)
      expect(diagJson).not.toContain(secretA)
      expect(diagJson).not.toContain(secretB)
      expect(diagJson).not.toContain('ghp_literal_canary')
      expect(diagJson).not.toContain('literal-bearer-canary')

      const badStdio = diag.mcpIsolation.servers.find(s => s.serverName === 'srv_bad')
      expect(badStdio?.status).toBe('literal-secret-flagged')
      expect(badStdio?.flaggedKeys).toEqual(['env.GITHUB_TOKEN'])

      const badHttp = diag.mcpIsolation.servers.find(s => s.serverName === 'srv_http_bad')
      expect(badHttp?.status).toBe('literal-secret-flagged')
      expect(badHttp?.flaggedKeys).toEqual(['headers.Authorization'])

      const goodMgr = diag.mcpIsolation.servers.find(s => s.source === 'mcpManager' && s.serverName === 'srv_a')
      expect(goodMgr?.status).toBe('credential-ref')
      expect(goodMgr?.credentialRefsCount).toBe(1)

      // On Linux with real bwrap userns support, verify bash cannot read cordis.patch.yml or see MCP/ambient secrets
      if (process.platform === 'linux' && probeLinuxBwrapUsernsSync(DEFAULT_BWRAP_PATH).usernsSupported) {
        const { spawn } = await import('node:child_process')
        let capturedExit = -1
        let capturedStdout = ''
        let capturedStderr = ''
        const fakeSubprocess = {
          spawn: (spec: { argv: readonly string[]; cwd: string; env?: Record<string, string> }) => {
            const done = new Promise((resolve, reject) => {
              const [cmd, ...args] = spec.argv
              const child = spawn(cmd!, args, { cwd: spec.cwd, env: spec.env, stdio: ['ignore', 'pipe', 'pipe'] })
              let out = ''
              let err = ''
              child.stdout.on('data', d => { out += String(d) })
              child.stderr.on('data', d => { err += String(d) })
              child.on('error', reject)
              child.on('close', (code) => {
                capturedExit = code ?? -1
                capturedStdout = out
                capturedStderr = err
                resolve({ exitCode: code ?? 0, stdout: out, stderr: err })
              })
            })
            return { done }
          },
          spawnTerminal: async () => {
            throw new Error('spawnTerminal not used in test')
          },
        }
        ctx.provide('subprocess' as never, fakeSubprocess as never)
        installRayHostKernelIsolation(ctx, () => rayHome, { dshHome, homeDir: root })

        await (ctx.get('subprocess' as never) as unknown as { spawn: (s: unknown) => { done: Promise<unknown> } }).spawn({
          argv: ['/bin/sh', '-c', `env; cat "${join(profileWeb, 'cordis.patch.yml')}" 2>&1 || true`],
          cwd: ws,
          env: {
            MCP_SECRET_A: secretA,
            DEEPSEEK_API_KEY: 'sk-ambient-host-secret-canary',
          },
        }).done

        expect(capturedExit).toBe(0)
        expect(capturedStdout).not.toContain(secretA)
        expect(capturedStdout).not.toContain('sk-ambient-host-secret-canary')
        expect(capturedStdout).not.toContain('ghp_literal_canary')
        expect(capturedStderr).not.toContain('ghp_literal_canary')
        expect(capturedStdout).toMatch(/Permission denied|EACCES|Operation not permitted|No such file/i)
      }
    } finally {
      if (prevDeepSeek === undefined) delete process.env['DEEPSEEK_API_KEY']
      else process.env['DEEPSEEK_API_KEY'] = prevDeepSeek
      if (prevDshTest === undefined) delete process.env['DSH_TEST_LEAK']
      else process.env['DSH_TEST_LEAK'] = prevDshTest
      await ctx.fiber.dispose()
    }
  })
})
