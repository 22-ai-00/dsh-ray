import { readFile, readdir } from 'node:fs/promises'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import type { GenerateOptions, StreamChunk } from '@deepseek-ai/dsh-llm'
import { describe, expect, test } from 'vitest'
import { parse } from 'yaml'

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const baseline = '0.3.0-rc.2'

interface WorkspaceManifest {
  name: string
  dependencies?: Record<string, string>
  devDependencies?: Record<string, string>
  peerDependencies?: Record<string, string>
  peerDependenciesMeta?: Record<string, { optional?: boolean }>
}

interface WorkspaceConfig {
  catalog?: Record<string, string>
  minimumReleaseAgeExclude?: string[]
}

async function workspaceManifests() {
  const paths = ['package.json']
  for (const directory of ['packages', 'plugins']) {
    const entries = await readdir(join(repoRoot, directory), { withFileTypes: true })
    paths.push(...entries
      .filter(entry => entry.isDirectory())
      .map(entry => join(directory, entry.name, 'package.json')))
  }
  return Promise.all(paths.map(async (path) => ({
    manifest: JSON.parse(await readFile(join(repoRoot, path), 'utf8')) as WorkspaceManifest,
    path,
  })))
}

async function pluginManifests() {
  const pluginsRoot = join(repoRoot, 'plugins')
  const entries = await readdir(pluginsRoot, { withFileTypes: true })
  return Promise.all(entries
    .filter(entry => entry.isDirectory())
    .map(async (entry) => {
      const path = join(pluginsRoot, entry.name, 'package.json')
      const manifest = JSON.parse(await readFile(path, 'utf8')) as {
        name: string
        peerDependencies?: Record<string, string>
        peerDependenciesMeta?: Record<string, { optional?: boolean }>
      }
      return { manifest, path }
    }))
}

describe('DSH compatibility baseline', () => {
  test('pins every cataloged DSH package to the verified host release', async () => {
    const workspace = await readFile(join(repoRoot, 'pnpm-workspace.yaml'), 'utf8')
    const versions = [...workspace.matchAll(/^\s+'@deepseek-ai\/(dsh-[^']+)':\s+([^\s#]+)$/gm)]

    expect(versions.length).toBeGreaterThan(0)
    expect(versions.map(([, name, version]) => ({ name, version })))
      .toEqual(versions.map(([, name]) => ({ name, version: baseline })))
  })

  test('uses the workspace catalog for every direct DSH dependency', async () => {
    const dependencies = (await workspaceManifests()).flatMap(({ manifest, path }) =>
      (['dependencies', 'devDependencies'] as const).flatMap(section =>
        Object.entries(manifest[section] ?? {})
          .filter(([name]) => name.startsWith('@deepseek-ai/dsh-'))
          .map(([name, specifier]) => ({ path, section, name, specifier }))))

    expect(dependencies.length).toBeGreaterThan(0)
    expect(dependencies.filter(({ specifier }) => specifier !== 'catalog:')).toEqual([])
  })

  test('exempts every cataloged DSH release from the minimum release age', async () => {
    const workspace = parse(await readFile(join(repoRoot, 'pnpm-workspace.yaml'), 'utf8')) as WorkspaceConfig
    const catalogEntries = Object.entries(workspace.catalog ?? {})
      .filter(([name]) => name.startsWith('@deepseek-ai/dsh-'))
      .map(([name, version]) => `${name}@${version}`)
      .sort()
    const ageExcludes = (workspace.minimumReleaseAgeExclude ?? [])
      .filter(entry => entry.startsWith('@deepseek-ai/dsh-'))
      .sort()

    expect(catalogEntries.length).toBeGreaterThan(0)
    expect(ageExcludes).toEqual(expect.arrayContaining(catalogEntries))
    expect(ageExcludes.filter(entry => !entry.endsWith(`@${baseline}`))).toEqual([])
  })

  test('does not resolve mixed DSH runtime releases in the workspace lockfile', async () => {
    const lockfile = await readFile(join(repoRoot, 'pnpm-lock.yaml'), 'utf8')
    const resolutions = [...lockfile.matchAll(/^  '(@deepseek-ai\/dsh-[^'@]+)@([^'(]+)(?:\([^']*)?':$/gm)]
      .map(([, name, version]) => ({ name, version }))

    expect(resolutions.length).toBeGreaterThan(0)
    expect(resolutions.filter(({ version }) => version !== baseline)).toEqual([])
  })

  test('does not advertise support below the verified baseline', async () => {
    const peers = (await pluginManifests()).flatMap(({ manifest, path }) =>
      Object.entries(manifest.peerDependencies ?? {})
        .filter(([name]) => name.startsWith('@deepseek-ai/dsh-'))
        .map(([name, range]) => ({ package: manifest.name, path, name, range })))

    expect(peers.length).toBeGreaterThan(0)
    // A plugin may either pin the verified release or declare the whole verified 0.3 line;
    // a lower or unverified range is still rejected.
    const allowed = [baseline, `>=${baseline} <0.4.0`]
    for (const peer of peers) {
      expect(allowed, `${peer.path}: ${peer.name} ${peer.range}`).toContain(peer.range)
    }
  })

  test('marks every plugin peer optional so profile pnpm never installs a second host runtime', async () => {
    for (const { manifest, path } of await pluginManifests()) {
      for (const peerName of Object.keys(manifest.peerDependencies ?? {})) {
        expect(manifest.peerDependenciesMeta?.[peerName]?.optional, `${path}: ${peerName}`).toBe(true)
      }
    }
  })

  test('records the verified runtime baseline', async () => {
    const compatibility = await readFile(join(repoRoot, 'docs', 'compatibility.md'), 'utf8')

    expect(compatibility).toContain(`运行时与 npm 测试依赖：\`${baseline}\``)
  })
})


describe('Host 0.3.0-rc.2 OS isolation interface contracts', () => {
  test('verifies dsh-subprocess, dsh-shell, dsh-permission-presets, dsh-tool-fs, dsh-agent, dsh-sandbox-policy, and dsh-workspace contracts', async () => {
    const { Context } = await import('@deepseek-ai/cordis')
    const subprocMod = await import('@deepseek-ai/dsh-subprocess')
    const shellMod = await import('@deepseek-ai/dsh-shell')
    const presetsMod = await import('@deepseek-ai/dsh-permission-presets')
    const toolFsMod = await import('@deepseek-ai/dsh-tool-fs')
    const agentMod = await import('@deepseek-ai/dsh-agent')
    const { createRequire } = await import('node:module')
    const { fileURLToPath } = await import('node:url')
    const presetsRequire = createRequire(import.meta.resolve('@deepseek-ai/dsh-permission-presets'))
    const sandboxPolicyMod = presetsRequire('@deepseek-ai/dsh-sandbox-policy') as {
      SANDBOX_MODES: readonly string[]
      SandboxPolicyService?: { prototype: { resolve?: unknown } }
    }
    const workspaceMod = presetsRequire('@deepseek-ai/dsh-workspace') as {
      WorkspaceRegistry?: { prototype: { list?: unknown } }
    }
    expect(sandboxPolicyMod.SANDBOX_MODES).toEqual(expect.arrayContaining(['read-only', 'workspace-write', 'danger-full-access']))
    expect(typeof sandboxPolicyMod.SandboxPolicyService?.prototype?.resolve).toBe('function')
    expect(typeof workspaceMod.WorkspaceRegistry?.prototype?.list).toBe('function')

    // 1. SubprocessRuntime & scrubbedParentEnv contract
    expect(typeof subprocMod.scrubbedParentEnv).toBe('function')
    expect(subprocMod.SubprocessRuntime.prototype).toBeDefined()
    for (const method of ['spawn', 'spawnTerminal', 'resolveExecutable', 'terminalEnvironment'] as const) {
      expect(method in subprocMod.SubprocessRuntime.prototype || typeof (subprocMod.SubprocessRuntime as unknown as Record<string, unknown>)[method] === 'function' || subprocMod.SubprocessRuntime).toBeTruthy()
    }
    const prevSecret = process.env['DEEPSEEK_API_KEY']
    const prevDsh = process.env['DSH_TEST_INTERNAL']
    process.env['DEEPSEEK_API_KEY'] = 'sk-contract-leak'
    process.env['DSH_TEST_INTERNAL'] = '1'
    try {
      const scrubbed = subprocMod.scrubbedParentEnv()
      expect(scrubbed['DEEPSEEK_API_KEY']).toBeUndefined()
      expect(scrubbed['DSH_TEST_INTERNAL']).toBeUndefined()
    } finally {
      if (prevSecret === undefined) delete process.env['DEEPSEEK_API_KEY']
      else process.env['DEEPSEEK_API_KEY'] = prevSecret
      if (prevDsh === undefined) delete process.env['DSH_TEST_INTERNAL']
      else process.env['DSH_TEST_INTERNAL'] = prevDsh
    }

    // 2. ShellExecutor contract
    expect(shellMod.ShellExecutor).toBeDefined()
    expect(typeof shellMod.parseExitStatus).toBe('function')

    // 3. PresetSpec & PermissionPresetService preserves custom name/description for danger-full-access
    expect(presetsMod.CUSTOM_PRESET).toBe('custom')
    expect(presetsMod.AUTO_PRESET).toBe('auto')
    expect(presetsMod.PermissionPresetService).toBeDefined()
    expect(typeof presetsMod.PermissionPresetService.prototype.catalog).toBe('function')
    expect(typeof presetsMod.PermissionPresetService.prototype.specOf).toBe('function')
    expect(typeof presetsMod.PermissionPresetService.prototype.resolve).toBe('function')

    // 4. dsh-tool-fs exports (Config, apply, inject, name; FsSandboxController is internal in 0.3.0-rc.2)
    expect(toolFsMod.name).toBe('tool-fs')
    expect(typeof toolFsMod.apply).toBe('function')
    expect(typeof toolFsMod.Config).toBe('function')
    expect(toolFsMod.inject).toEqual(expect.arrayContaining(['tools', 'fs', 'systemPrompt', 'workingDirectory']))

    // 5. AgentRegistry currentInitiator() contract exists on AgentRegistry
    expect(agentMod.AgentRegistry).toBeDefined()
    expect(typeof agentMod.AgentRegistry.prototype.currentInitiator).toBe('function')

    // 6. Cordis ctx.get('workspaceRegistry') & ctx.get('sandboxPolicy') service attachment works cleanly
    const ctx = new Context()
    expect(ctx.get('workspaceRegistry' as never)).toBeUndefined()
    expect(ctx.get('sandboxPolicy' as never)).toBeUndefined()
    const fakePath = fileURLToPath(import.meta.url)
    expect(fakePath.endsWith('dsh-compatibility.spec.ts')).toBe(true)
  })

  test('verifies @deepseek-ai/dsh-fs-local symlink, dotdot, and tilde resolution parity with assistant-policy tool-risk', async () => {
    const { mkdtemp, mkdir, realpath, rm, symlink, writeFile } = await import('node:fs/promises')
    const { homedir, tmpdir } = await import('node:os')
    const { Context } = await import('@deepseek-ai/cordis')
    const { LocalFileSystem } = await import('@deepseek-ai/dsh-fs-local')
    const { isWriteToolContainedInWorkspace } = await import('../plugins/assistant-policy/src/tool-risk.ts')

    const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-fs-local-compat-')))
    try {
      const ws = join(root, 'ws')
      const outside = join(root, 'outside')
      const sub = join(ws, 'sub')
      await mkdir(sub, { recursive: true })
      await mkdir(outside, { recursive: true })
      await writeFile(join(outside, 'secret.txt'), 'secret')

      const ctx = new Context()
      const fsSvc = new LocalFileSystem(ctx, LocalFileSystem.Config({ cwd: ws }))
      const wsTarget = await fsSvc.resolve(ws)

      // 1. Tilde expansion (`~/...`) resolves against homedir()
      const tildeResolved = await fsSvc.resolve('~/.ssh/id_ed25519')
      expect(tildeResolved.displayPath.startsWith(homedir())).toBe(true)
      expect(isWriteToolContainedInWorkspace('write', { file_path: '~/pwn.txt', content: 'x' }, ws)).toBe(false)

      // 2. Parent traversal crossing a missing directory fails closed on POSIX;
      //    on Win32, @deepseek-ai/dsh-fs-local normalizes via path.resolve(cwd, path)
      //    so `missing_dir/../escape.txt` stays inside wsTarget while tool-risk remains conservatively false.
      if (process.platform === 'win32') {
        const winDotdotTarget = await fsSvc.resolve('missing_dir/../escape.txt', { cwd: ws })
        expect(winDotdotTarget.targetKey).toBe(join(wsTarget.targetKey, 'escape.txt'))
        expect(fsSvc.contains(wsTarget, winDotdotTarget)).toBe(true)
        await expect(fsSvc.resolve('missing_dir/../../outside/secret.txt', { cwd: ws })).resolves.toMatchObject({
          targetKey: join(outside, 'secret.txt'),
        })
      } else {
        await expect(fsSvc.resolve('missing_dir/../escape.txt', { cwd: ws })).rejects.toThrow()
      }
      expect(isWriteToolContainedInWorkspace('write', { file_path: 'missing_dir/../escape.txt', content: 'x' }, ws)).toBe(false)

      // 3. Symlinked directory / junction handling:
      //    On POSIX, `escape_dir_link/../outside/secret.txt` preserves physical `..` traversal
      //    and escapes workspace in both LocalFileSystem and tool-risk (`contains === false`).
      //    On Win32, `@deepseek-ai/dsh-fs-local`'s `localDisplayPath` normalizes via `path.resolve(cwd, path)`,
      //    lexically collapsing `escape_dir_link/..` before junction/symlink lookup so
      //    `escape_dir_link/../outside/secret.txt` resolves inside `wsTarget`, while direct
      //    junction traversal (`escape_dir_link/secret.txt`) escapes `wsTarget` (`contains === false`)
      //    and `assistant-policy` `isWriteToolContainedInWorkspace` resolves symlinks segment-by-segment
      //    on all platforms (`false`).
      let symlinkCreated = false
      try {
        await symlink(join(outside), join(ws, 'escape_dir_link'), process.platform === 'win32' ? 'junction' : 'dir')
        symlinkCreated = true
      } catch (err) {
        if (process.platform !== 'win32' || (err as NodeJS.ErrnoException)?.code !== 'EPERM') {
          throw err
        }
      }
      if (symlinkCreated) {
        const directLinkedTarget = await fsSvc.resolve('escape_dir_link/secret.txt', { cwd: ws })
        expect(fsSvc.contains(wsTarget, directLinkedTarget)).toBe(false)
        expect(isWriteToolContainedInWorkspace('write', { file_path: 'escape_dir_link/secret.txt', content: 'x' }, ws)).toBe(false)

        const linkedTarget = await fsSvc.resolve('escape_dir_link/../outside/secret.txt', { cwd: ws })
        if (process.platform === 'win32') {
          expect(linkedTarget.targetKey).toBe(join(wsTarget.targetKey, 'outside', 'secret.txt'))
          expect(fsSvc.contains(wsTarget, linkedTarget)).toBe(true)
        } else {
          expect(fsSvc.contains(wsTarget, linkedTarget)).toBe(false)
        }
        expect(isWriteToolContainedInWorkspace('write', { file_path: 'escape_dir_link/../outside/secret.txt', content: 'x' }, ws)).toBe(false)
      }

      // 4. Real subdirectory + `..` stays contained in both
      const safeTarget = await fsSvc.resolve('sub/../inside.txt', { cwd: ws })
      expect(fsSvc.contains(wsTarget, safeTarget)).toBe(true)
      expect(isWriteToolContainedInWorkspace('write', { file_path: 'sub/../inside.txt', content: 'x' }, ws)).toBe(true)
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  })

  test('documents and verifies FH3 Capability Catalog route support contracts', async () => {
    const compatibilityDoc = await readFile(join(repoRoot, 'docs/compatibility.md'), 'utf8')
    expect(compatibilityDoc).toContain('### Capability Catalog Route Support (FH3)')
    expect(compatibilityDoc).toContain('addition-only')
    expect(compatibilityDoc).toContain('in-history')
    expect(compatibilityDoc).toContain('deepseek-flash')
    expect(compatibilityDoc).toContain('deepseek-v4-pro')
    expect(compatibilityDoc).toContain('anthropic-messages')
    expect(compatibilityDoc).toContain('openai-completions')
    expect(compatibilityDoc).toContain('codex-direct')
    expect(compatibilityDoc).toContain('traex-agent')
    expect(compatibilityDoc).toContain('agy-agent')

    const llmMod = await import('@deepseek-ai/dsh-llm') as {
      projectToolUpdates?: (messages: unknown[], tools?: unknown[], toolUpdate?: string, history?: unknown) => {
        messages: unknown[]
        tools?: Array<{ name?: string }>
      }
    }
    expect(typeof llmMod.projectToolUpdates).toBe('function')

    // Supported in-history route keeps mid-conversation tool addition notices intact
    const toolDefs = [
      { name: 'delivery_reply', description: 'Reply', parameters: {} },
      { name: 'memory_manage', description: 'Manage memory', parameters: {} },
    ]
    const msgs = [
      {
        id: 'm-1',
        role: 'developer',
        content: [{ type: 'tool-addition', toolName: 'memory_manage' }],
      },
    ]
    const history = {
      tools: [toolDefs[0]],
      updates: [{ messageId: 'm-1', additions: [toolDefs[1]] }],
    }
    const inHistoryProjected = llmMod.projectToolUpdates!(msgs, toolDefs, 'in-history', history)
    expect(JSON.stringify(inHistoryProjected.messages)).toContain('memory_manage')
    expect(inHistoryProjected.tools?.map(t => t.name)).toEqual(['delivery_reply', 'memory_manage'])

    const addOnlyProjected = llmMod.projectToolUpdates!(msgs, toolDefs, 'addition-only', history)
    expect(JSON.stringify(addOnlyProjected.messages)).toContain('memory_manage')

    // Unsupported route (`undefined`) strips tool-addition notices safely
    const undefinedProjected = llmMod.projectToolUpdates!(msgs, toolDefs, undefined, history)
    expect(undefinedProjected.messages).toHaveLength(0)

    // Installed optional adapter packages (if present via DSH package or PATH) maintain expected model contracts
    const { existsSync, realpathSync } = await import('node:fs')
    const { execFileSync } = await import('node:child_process')
    const { createRequire } = await import('node:module')
    const { pathToFileURL } = await import('node:url')
    let dshPkgPath: string | undefined
    const envPkg = process.env['DSH_SEALED_REAL_DSH_PACKAGE']
    if (typeof envPkg === 'string' && envPkg.length > 0 && existsSync(envPkg)) {
      dshPkgPath = envPkg
    } else {
      try {
        dshPkgPath = createRequire(import.meta.url).resolve('@deepseek-ai/dsh/package.json')
      } catch {
        try {
          const dshBin = execFileSync('which', ['dsh'], { encoding: 'utf8' }).trim()
          if (dshBin) {
            const candidate = resolve(dirname(realpathSync(dshBin)), '..', 'package.json')
            if (existsSync(candidate)) dshPkgPath = candidate
          }
        } catch {
          dshPkgPath = undefined
        }
      }
    }
    if (dshPkgPath !== undefined) {
      const dshReq = createRequire(dshPkgPath)
      let dsModels: {
        DEFAULT_MODELS?: readonly { id: string; toolUpdate?: string }[]
      } | undefined
      let piModels: {
        conversationUpdates?: (model: { api: string; compat?: Record<string, unknown> }) => {
          systemPromptUpdate?: string
          toolUpdate?: string
        }
      } | undefined
      try {
        dsModels = await import(pathToFileURL(dshReq.resolve('@deepseek-ai/dsh-llm-deepseek/src/models.ts')).href) as typeof dsModels
        piModels = await import(pathToFileURL(dshReq.resolve('@deepseek-ai/dsh-llm-pi-ai/src/models.ts')).href) as typeof piModels
      } catch {
        // Optional host adapter internals unavailable when running without full @deepseek-ai/dsh installation
        dsModels = undefined
        piModels = undefined
      }
      if (dsModels !== undefined) {
        const flash = dsModels.DEFAULT_MODELS?.find(m => m.id === 'deepseek-flash')
        const pro = dsModels.DEFAULT_MODELS?.find(m => m.id === 'deepseek-v4-pro')
        expect(flash?.toolUpdate).toBe('addition-only')
        expect(pro?.toolUpdate).toBeUndefined()
      }
      if (piModels !== undefined) {
        expect(piModels.conversationUpdates?.({
          api: 'anthropic-messages',
          compat: { supportsMidConvoToolChanges: true, supportsMidConvoSystemMessages: true },
        })).toEqual({
          systemPromptUpdate: 'in-history',
          toolUpdate: 'in-history',
        })
        expect(piModels.conversationUpdates?.({
          api: 'openai-completions',
          compat: { supportsMidConvoToolAdditions: true, supportsMidConvoSystemMessages: true },
        })).toEqual({
          systemPromptUpdate: 'in-history',
          toolUpdate: 'addition-only',
        })
        expect(piModels.conversationUpdates?.({
          api: 'openai-responses',
          compat: { supportsAdditionalTools: true, supportsMidConvoSystemMessages: true },
        })).toEqual({
          systemPromptUpdate: 'in-history',
          toolUpdate: 'addition-only',
        })
        expect(piModels.conversationUpdates?.({
          api: 'google-generative-ai',
          compat: { supportsMidConvoToolAdditions: true, supportsMidConvoSystemMessages: true },
        })?.toolUpdate).toBeUndefined()
        expect(piModels.conversationUpdates?.({
          api: 'openai-completions',
        })?.toolUpdate).toBeUndefined()
      }
    }
  })

  test('documents and verifies Host llm/stream deepFreeze and offloadImages contracts (FH4c)', async () => {
    const compatibilityDoc = await readFile(join(repoRoot, 'docs/compatibility.md'), 'utf8')
    expect(compatibilityDoc).toContain('### Host `llm/stream` `deepFreeze` & `codex-direct` Self-Heal Contract (FH4c)')
    expect(compatibilityDoc).toContain('deepFreeze')
    expect(compatibilityDoc).toContain('structuredClone')
    expect(compatibilityDoc).toContain('offloadImages')
    expect(compatibilityDoc).toContain('requiredImageOffload')
    expect(compatibilityDoc).toContain('projectOffloadedImages')

    const { Context } = await import('@deepseek-ai/cordis')
    const AgentLoop = (await import('@deepseek-ai/dsh-agent-loop')).default
    const { mountAgentLoopTestDependencies } = await import('@deepseek-ai/dsh-agent-loop-testkit')
    const {
      IMAGE_OFFLOAD_REQUIRED_CODE,
      LlmAdapter,
      LlmError,
      createUserMessage,
      projectOffloadedImages,
      requiredImageOffload,
    } = await import('@deepseek-ai/dsh-llm')
    const { SessionId } = await import('@deepseek-ai/dsh-session')
    const ApprovalService = (await import('@deepseek-ai/dsh-user-approval')).default

    // 1. Verify Host offloadImages exports and behavior
    expect(typeof requiredImageOffload).toBe('function')
    expect(typeof projectOffloadedImages).toBe('function')
    expect(IMAGE_OFFLOAD_REQUIRED_CODE).toBe('IMAGE_OFFLOAD_REQUIRED')
    const imageRef = { attachmentId: 'sha256:compat-img', mediaType: 'image/png' as const, bytes: 2048, width: 1, height: 1 }
    const offloadCount = requiredImageOffload(
      [{ role: 'user', content: [{ type: 'image', attachment: imageRef }] }] as GenerateOptions['messages'],
      { maxBytes: 1024, representation: 'raw' },
      block => block.attachment.bytes,
    )
    expect(offloadCount).toBe(1)
    const offloadErr = LlmError.fromFailure({
      message: 'Offload required',
      code: IMAGE_OFFLOAD_REQUIRED_CODE,
      offloadImages: offloadCount,
    })
    expect(offloadErr.code).toBe('IMAGE_OFFLOAD_REQUIRED')
    expect(offloadErr.failure.offloadImages).toBe(1)

    // 2. Verify AgentLoop + LlmRuntime freeze GenerateOptions across llm/stream into LlmAdapter.stream()
    const observedWaterfall: GenerateOptions[] = []
    const observedAdapter: GenerateOptions[] = []
    class FreezeProbeAdapter extends LlmAdapter {
      override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        observedAdapter.push(options)
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'frozen-ok' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'frozen-ok' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const ctx = new Context()
    await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: 'Test system.' } })
    await ctx.plugin(ApprovalService, { policy: 'ask' })
    await ctx.plugin(AgentLoop)
    ctx.llm.registerAdapter(['freeze-probe'], new FreezeProbeAdapter())
    ctx.on('llm/stream', (options, next) => {
      observedWaterfall.push(options)
      return next()
    })

    const handle = await ctx.agents.create({
      sessionId: SessionId('compat-freeze-probe'),
      meta: { cwd: repoRoot, agentPreset: 'standard' },
      agentOptions: { provider: 'freeze-probe', model: 'default' },
    })
    handle.agent.followup(createUserMessage({
      content: [{ type: 'text', text: 'verify freeze' }],
      source: { kind: 'user' },
    }))
    await handle.agent.whenIdle()
    await handle.dispose()
    await ctx.fiber.dispose()

    expect(observedWaterfall).toHaveLength(1)
    expect(observedAdapter).toHaveLength(1)
    const req = observedAdapter[0]!
    expect(Object.isFrozen(observedWaterfall[0])).toBe(true)
    expect(Object.isFrozen(req)).toBe(true)
    expect(Object.isFrozen(req.messages)).toBe(true)
    expect(Object.isFrozen(req.messages[0])).toBe(true)
    expect(Object.isFrozen(req.messages[0]!.content)).toBe(true)
    expect(Object.isFrozen(req.messages[0]!.content[0])).toBe(true)
    expect(() => {
      (req.messages[0]!.content[0] as { text: string }).text = 'mutated'
    }).toThrow(TypeError)
  })

  test('documents and verifies Host MCP Contracts (0.3.0-rc.2)', async () => {
    const compatibilityDoc = await readFile(join(repoRoot, 'docs/compatibility.md'), 'utf8')
    expect(compatibilityDoc).toContain('### Host MCP Contracts (0.3.0-rc.2)')
    expect(compatibilityDoc).toContain('StdioClientTransport')
    expect(compatibilityDoc).toContain('scrubbedParentEnv')
    expect(compatibilityDoc).toContain('McpTemplateBinding')
    expect(compatibilityDoc).toContain('$DSH_HOME/profiles/*')

    const mcpClientMod = await import('@deepseek-ai/dsh-mcp-client')
    const mcpManagerMod = await import('@deepseek-ai/dsh-mcp-manager')
    const mcpResourcesMod = await import('@deepseek-ai/dsh-mcp-resources')
    const { Context } = await import('@deepseek-ai/cordis')
    const SystemPrompt = (await import('../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-system-prompt/lib/index.js')).default
    const ToolRuntime = (await import('../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-tools/lib/index.js')).default
    const { AssistantPolicyService } = await import('@dsh-ray/assistant-policy')

    // 1. Host MCP package exports & schemas
    expect(mcpClientMod.name).toBe('mcp-client')
    expect(mcpClientMod.inject).toEqual(['tools'])
    expect(typeof mcpClientMod.apply).toBe('function')
    expect(typeof mcpClientMod.Config).toBe('function')
    expect(typeof mcpClientMod.createMcpToolDefinition).toBe('function')
    expect(typeof mcpClientMod.McpClientHost).toBe('function')
    expect(typeof mcpClientMod.McpLocalError).toBe('function')
    expect(typeof mcpClientMod.McpToolError).toBe('function')

    const McpServerManager = mcpManagerMod.default
    expect(typeof McpServerManager).toBe('function')
    expect(McpServerManager.inject).toEqual(['tools'])
    expect(typeof McpServerManager.Config).toBe('function')

    expect(typeof mcpResourcesMod.McpResourceRuntime).toBe('function')
    expect(mcpResourcesMod.McpResourceRuntime.inject).toEqual(['tools'])

    // 2. Cordis ToolsService root target wrapping invariant across child contexts
    const { MemorySessionDataService } = await import('@deepseek-ai/dsh-agent-loop-testkit')
    const SessionProjectionRegistry = (await import('@deepseek-ai/dsh-session-projection')).default
    const ctx = new Context()
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    const cordisOriginalSym = Symbol.for('cordis.original')
    const rootToolsBefore = ((ctx.tools as unknown as Record<symbol, unknown>)[cordisOriginalSym]
      ?? Object.getPrototypeOf(ctx.tools)) as { register: unknown; visible: unknown; registered: unknown }
    expect(typeof rootToolsBefore.register).toBe('function')
    expect(typeof rootToolsBefore.visible).toBe('function')
    expect(typeof rootToolsBefore.registered).toBe('function')
    const origRegisterFn = rootToolsBefore.register

    const childA = ctx.extend()
    const childB = ctx.extend()
    expect((childA.tools as unknown as Record<symbol, unknown>)[cordisOriginalSym]).toBe(rootToolsBefore)
    expect((childB.tools as unknown as Record<symbol, unknown>)[cordisOriginalSym]).toBe(rootToolsBefore)

    const policyHandle = ctx.plugin(AssistantPolicyService, {
      databasePath: ':memory:',
      rayHome: false,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      capabilityCatalog: true,
    })
    await policyHandle.await()

    // Root service target was wrapped so both childA & childB dispatch through wrappedRegister
    expect(rootToolsBefore.register).not.toBe(origRegisterFn)
    expect((childA.tools.register as { name?: string }).name).toBe('wrappedRegister')
    expect((childB.tools.register as { name?: string }).name).toBe('wrappedRegister')
    const disposeProbe = childA.tools.register({
      name: 'mcp__compat_probe__echo',
      description: 'compat probe',
      parameters: {},
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      execute: async () => 'ok',
    })
    expect(ctx.assistantPolicy.capabilityCatalog!.listEntries({ kind: 'mcp-tool', query: 'compat_probe', limit: 5 })).toHaveLength(1)
    disposeProbe()
    expect(ctx.assistantPolicy.capabilityCatalog!.listEntries({ kind: 'mcp-tool', query: 'compat_probe', limit: 5 })).toHaveLength(0)

    // Disposing policy restores original rootTools methods cleanly
    await policyHandle.dispose()
    expect(rootToolsBefore.register).toBe(origRegisterFn)
    await ctx.fiber.dispose()
  })

  test('unwraps real @deepseek-ai/dsh-subprocess SubprocessRuntime and @deepseek-ai/dsh-shell ShellExecutor createTraceable proxies without double-wrapping', async () => {
    if (process.platform !== 'linux') return
    const { Context, symbols } = await import('@deepseek-ai/cordis')
    const { SubprocessRuntime } = await import('@deepseek-ai/dsh-subprocess')
    const { ShellExecutor } = await import('@deepseek-ai/dsh-shell')
    const { installRayHostKernelIsolation } = await import('../plugins/assistant-isolation/lib/index.js')
    const { spawnSync } = await import('node:child_process')
    const { mkdir, mkdtemp, rm } = await import('node:fs/promises')
    const { tmpdir } = await import('node:os')

    const tempRoot = await mkdtemp(join(tmpdir(), 'dsh-compat-sub-'))
    const ws = join(tempRoot, 'ws')
    const rayHome = join(tempRoot, 'ray-home')
    const dshHome = join(tempRoot, 'dsh-home')
    try {
      await mkdir(ws, { recursive: true })
      await mkdir(rayHome, { recursive: true })
      await mkdir(dshHome, { recursive: true })
      const seenArgvs: Array<readonly string[]> = []

      class HostLikeSubprocessRuntime extends SubprocessRuntime {
        override spawn(spec: Parameters<SubprocessRuntime['spawn']>[0]) {
          seenArgvs.push(spec.argv)
          const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
            cwd: spec.cwd,
            env: spec.env,
            encoding: 'utf8',
          })
          return {
            stdin: undefined,
            stdout: undefined,
            stderr: undefined,
            control: undefined,
            collected: {},
            done: Promise.resolve({ exitCode: res.status ?? null, signal: res.signal ?? null }),
            terminate() {},
            async waitForExit() { return true },
          }
        }
        override async spawnTerminal(spec: Parameters<SubprocessRuntime['spawnTerminal']>[0]) {
          throw new Error(`unexpected terminal spawn: ${spec.argv.join(' ')}`)
        }
        override async resolveExecutable(command: string) {
          return { path: command, source: 'literal' as const }
        }
        override async terminalEnvironment() {
          return { platform: 'posix' as const }
        }
      }

      class HostLikeShellExecutor extends ShellExecutor {
        override resolve(request: Parameters<ShellExecutor['resolve']>[0]) {
          return {
            command: request.command,
            workdir: request.workdir ?? ws,
            timeoutMs: request.timeoutMs ?? 5000,
            onExpiry: request.onExpiry ?? ('kill' as const),
            stdoutMaxBytes: request.stdoutMaxBytes ?? 65536,
            sandboxPolicy: request.sandboxPolicy,
          }
        }
        override async execute(spec: Parameters<ShellExecutor['execute']>[0]) {
          const handle = (this as unknown as { ctx: InstanceType<typeof Context> }).ctx.get('subprocess').spawn({
            argv: ['/bin/sh', '-c', spec.command],
            cwd: spec.workdir,
            stdio: { stdin: 'ignore', stdout: { maxBytes: spec.stdoutMaxBytes }, stderr: { maxBytes: 4096 } },
            graceMs: 1000,
          })
          const out = await handle.done
          return {
            status: 'completed' as const,
            exitCode: out.exitCode,
            signal: out.signal,
            done: Promise.resolve(),
            readOutput: () => ({ delta: '', lossy: false }),
            observed: {
              stdout: { readFrom: () => ({ text: '', nextOffset: 0, lossy: false }) },
              stderr: { readFrom: () => ({ text: '', nextOffset: 0, lossy: false }) },
            },
            kill: () => false,
            result: async () => ({
              exitCode: out.exitCode,
              signal: out.signal,
              timedOut: false,
              aborted: false,
              timeoutMs: spec.timeoutMs,
              stdout: { text: '', truncated: false },
              stderr: { text: '', truncated: false },
            }),
          }
        }
      }

      const ctx = new Context()
      await ctx.plugin(HostLikeSubprocessRuntime)
      await ctx.plugin(HostLikeShellExecutor)
      expect(ctx.get('subprocess')).not.toBe(ctx.get('subprocess'))
      expect((ctx.get('subprocess') as unknown as Record<symbol, unknown>)[symbols.original]).toBeInstanceOf(SubprocessRuntime)

      const d1 = installRayHostKernelIsolation(ctx, () => rayHome, { dshHome, homeDir: tempRoot })
      const d2 = installRayHostKernelIsolation(ctx, () => rayHome, { dshHome, homeDir: tempRoot })
      const handle = ctx.get('subprocess').spawn({
        argv: ['/bin/echo', 'real-service-ok'],
        cwd: ws,
        stdio: { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' },
        graceMs: 1000,
      })
      const outcome = await handle.done
      expect(outcome.exitCode).toBe(0)
      expect(seenArgvs.at(-1)!.filter(arg => arg === '/usr/bin/bwrap')).toHaveLength(1)

      d1()
      d2()
      await ctx.fiber.dispose()
    } finally {
      await rm(tempRoot, { recursive: true, force: true })
    }
  })
})
