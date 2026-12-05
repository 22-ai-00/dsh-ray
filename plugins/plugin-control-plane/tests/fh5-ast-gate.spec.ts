import { afterEach, describe, expect, test } from 'vitest'
import { spawnSync } from 'node:child_process'
import { chmodSync, mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { AssistantVerifierService } from '@dsh-ray/assistant-verifier'
import { normalizeDeclaredPermissions } from '@dsh-ray/assistant-growth-contract'
import {
  RayStatefulHotplugService,
  inspectPluginAstSafety,
} from '../src/index.js'

const createdRoots: string[] = []
const createdContexts: Context[] = []

afterEach(async () => {
  while (createdContexts.length > 0) {
    const ctx = createdContexts.pop()!
    try { await ctx.fiber.dispose() } catch { /* ignore */ }
  }
  while (createdRoots.length > 0) {
    const root = createdRoots.pop()!
    try { rmSync(root, { recursive: true, force: true }) } catch { /* ignore */ }
  }
})

async function createAdmittedHost(prefix = 'ray-fh5-ast-'): Promise<{
  ctx: Context
  rayHome: string
  hotplug: RayStatefulHotplugService
}> {
  const root = mkdtempSync(join(tmpdir(), prefix))
  chmodSync(root, 0o700)
  createdRoots.push(root)
  const rayHome = join(root, '.ray')
  const ctx = new Context()
  createdContexts.push(ctx)
  await ctx.plugin(AssistantPolicyService as never, {
    databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
    rayHome,
    proposalMaintenanceIntervalMs: 0,
  } as never)
  const policySvc = ctx.get('assistantPolicy' as never) as unknown as AssistantPolicyService
  await policySvc.raySelf?.whenReady()
  await ctx.plugin(AssistantVerifierService as never, {
    databasePath: join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
    tickIntervalMs: 0,
    authorities: [],
    profiles: [],
    requireAcceptance: false,
  } as never)
  const verifier = ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService
  void verifier
  await ctx.plugin(RayStatefulHotplugService as never, undefined as never)
  const hotplug = ctx.get('rayHotplug' as never) as unknown as RayStatefulHotplugService
  await hotplug.whenReady()
  return { ctx, rayHome, hotplug }
}

describe('FH5 TS AST static gate & tightened virtual stubs', () => {
  test('accepts Tier A pure builtins and explicit read-only Tier B fs APIs for .ts and .mjs', async () => {
    const { hotplug } = await createAdmittedHost()
    const runtime = hotplug.getRuntime()!

    const tsStage = await runtime.stageAndTrialPlugin({
      slug: 'fh5-safe-ts',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      permissions: { hostApis: ['tools'] },
      files: [
        {
          path: 'index.ts',
          content: `
import { createHash } from 'node:crypto'
import { join } from 'node:path'
import { existsSync, readFileSync } from 'node:fs'
import { readFile } from 'node:fs/promises'

export default function apply(ctx: any) {
  ctx.provide('fh5SafeTs', {
    digest: (s: string) => createHash('sha256').update(s).digest('hex'),
    joinPath: join,
    canRead: typeof existsSync === 'function' && typeof readFileSync === 'function' && typeof readFile === 'function',
  })
}
`,
        },
      ],
      reason: 'allow Tier A pure builtins and Tier B read-only fs',
    })
    expect(tsStage.ok, tsStage.reason).toBe(true)

    const mjsStage = await runtime.stageAndTrialPlugin({
      slug: 'fh5-safe-mjs',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      files: [
        {
          path: 'index.mjs',
          content: `
import { randomUUID } from 'node:crypto'
import { readdirSync } from 'node:fs'

export default function apply(ctx) {
  ctx.provide('fh5SafeMjs', {
    id: () => randomUUID(),
    hasReaddir: typeof readdirSync === 'function',
  })
}
`,
        },
      ],
      reason: 'allow pure builtins and read-only fs in plain .mjs',
    })
    expect(mjsStage.ok, mjsStage.reason).toBe(true)
  })

  test('rejects Tier B fs write APIs, opaque fs imports, and Tier C banned builtins in both .ts and .mjs', async () => {
    const { hotplug } = await createAdmittedHost()
    const runtime = hotplug.getRuntime()!

    const cases: Array<{ name: string; entryFile: string; code: string; expectedPattern: RegExp }> = [
      {
        name: 'node:child_process in .ts',
        entryFile: 'index.ts',
        code: `import { execSync } from 'node:child_process'; export default () => { void execSync }`,
        expectedPattern: /RAY_AST_BANNED_MODULE|child_process/i,
      },
      {
        name: 'node:child_process in .mjs (!hasTs path)',
        entryFile: 'index.mjs',
        code: `import { spawn } from 'node:child_process'; export default () => { void spawn }`,
        expectedPattern: /RAY_AST_BANNED_MODULE|child_process/i,
      },
      {
        name: 'writeFileSync from node:fs',
        entryFile: 'index.ts',
        code: `import { writeFileSync } from 'node:fs'; export default () => { void writeFileSync }`,
        expectedPattern: /RAY_AST_BANNED_FS_WRITE|writeFileSync/i,
      },
      {
        name: 'opaque namespace import * as fs from node:fs',
        entryFile: 'index.mjs',
        code: `import * as fs from 'node:fs'; export default () => { void fs }`,
        expectedPattern: /RAY_AST_BANNED_FS_WRITE|namespace/i,
      },
      {
        name: 'fs/promises writeFile',
        entryFile: 'index.ts',
        code: `import { writeFile } from 'node:fs/promises'; export default () => { void writeFile }`,
        expectedPattern: /RAY_AST_BANNED_FS_WRITE|writeFile/i,
      },
      {
        name: 'node:worker_threads',
        entryFile: 'index.ts',
        code: `import { Worker } from 'node:worker_threads'; export default () => { void Worker }`,
        expectedPattern: /RAY_AST_BANNED_MODULE|worker_threads/i,
      },
      {
        name: 'node:vm',
        entryFile: 'index.mjs',
        code: `import vm from 'node:vm'; export default () => { void vm }`,
        expectedPattern: /RAY_AST_BANNED_MODULE|vm/i,
      },
      {
        name: 'node:module createRequire',
        entryFile: 'index.ts',
        code: `import { createRequire } from 'node:module'; export default () => { void createRequire }`,
        expectedPattern: /RAY_AST_BANNED_MODULE|node:module/i,
      },
      {
        name: 'node:sqlite',
        entryFile: 'index.mjs',
        code: `import { DatabaseSync } from 'node:sqlite'; export default () => { void DatabaseSync }`,
        expectedPattern: /RAY_AST_BANNED_MODULE|sqlite/i,
      },
    ]

    for (const c of cases) {
      const res = await runtime.stageAndTrialPlugin({
        slug: `ast-neg-${cases.indexOf(c)}`,
        version: '1.0.0',
        kind: 'service',
        entryFile: c.entryFile,
        files: [{ path: c.entryFile, content: c.code }],
        reason: c.name,
      })
      expect(res.ok, `${c.name} should be rejected`).toBe(false)
      expect(res.reason ?? '', c.name).toMatch(c.expectedPattern)
    }
  })

  test('rejects dynamic import, require, eval, Function, process.env, escapes, and self-attestation exports', async () => {
    const { hotplug } = await createAdmittedHost()
    const runtime = hotplug.getRuntime()!

    const escapeCases: Array<{ label: string; entryFile: string; code: string; match: RegExp }> = [
      {
        label: 'dynamic import()',
        entryFile: 'index.ts',
        code: `export default async () => { return await import('node:fs') }`,
        match: /RAY_AST_DYNAMIC_IMPORT/i,
      },
      {
        label: 'require()',
        entryFile: 'index.mjs',
        code: `export default () => require('node:fs')`,
        match: /RAY_AST_DYNAMIC_REQUIRE/i,
      },
      {
        label: 'eval()',
        entryFile: 'index.mjs',
        code: `export default () => eval('1 + 1')`,
        match: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'new Function()',
        entryFile: 'index.ts',
        code: `export default () => new Function('return 1')()`,
        match: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'process.env read',
        entryFile: 'index.ts',
        code: `export default () => process.env['HOME']`,
        match: /RAY_AST_BANNED_PROCESS_API/i,
      },
      {
        label: 'process.getBuiltinModule escape',
        entryFile: 'index.mjs',
        code: `export default () => process.getBuiltinModule('fs')`,
        match: /RAY_AST_BANNED_PROCESS_API/i,
      },
      {
        label: 'bare process aliasing',
        entryFile: 'index.mjs',
        code: `export default () => { const p = process; return p }`,
        match: /RAY_AST_BANNED_PROCESS_API/i,
      },
      {
        label: 'globalThis computed escape',
        entryFile: 'index.mjs',
        code: `export default () => globalThis['process']`,
        match: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'verifyTrial self-attestation export',
        entryFile: 'index.ts',
        code: `export function verifyTrial() { return true }\nexport default () => {}`,
        match: /RAY_SELF_ATTESTATION_REJECTED/i,
      },
    ]

    for (let i = 0; i < escapeCases.length; i += 1) {
      const ec = escapeCases[i]!
      const res = await runtime.stageAndTrialPlugin({
        slug: `ast-esc-${i}`,
        version: '1.0.0',
        kind: 'service',
        entryFile: ec.entryFile,
        files: [{ path: ec.entryFile, content: ec.code }],
        reason: ec.label,
      })
      expect(res.ok, `${ec.label} must fail AST gate`).toBe(false)
      expect(res.reason ?? '', ec.label).toMatch(ec.match)
    }
  })

  test('enforces astObservedApis subset of declaredPermissions.hostApis at both AST and compile/stage time', async () => {
    const undeclaredSub = inspectPluginAstSafety(
      [{ path: 'index.ts', content: `export default function apply(ctx: any) { return ctx.subprocess.spawn({ argv: ['/bin/echo', 'hi'], cwd: '.' }) }` }],
      { declaredPermissions: normalizeDeclaredPermissions({ hostApis: ['tools'] }) },
    )
    expect(undeclaredSub.ok).toBe(false)
    expect(undeclaredSub.violations.some(v => v.code === 'RAY_AST_UNDECLARED_HOST_API')).toBe(true)

    const destructuredState = inspectPluginAstSafety(
      [{ path: 'index.mjs', content: `export default function apply(ctx) { const { rayPluginState } = ctx; return rayPluginState }` }],
      { declaredPermissions: normalizeDeclaredPermissions({ hostApis: [] }) },
    )
    expect(destructuredState.ok).toBe(false)
    expect(destructuredState.violations.some(v => v.code === 'RAY_AST_UNDECLARED_HOST_API')).toBe(true)

    const bracketGetSub = inspectPluginAstSafety(
      [{ path: 'index.mjs', content: `export default function apply(ctx) { return ctx['get']('subprocess') }` }],
      { declaredPermissions: normalizeDeclaredPermissions({ hostApis: [] }) },
    )
    expect(bracketGetSub.ok).toBe(false)
    expect(bracketGetSub.violations.some(v => v.code === 'RAY_AST_UNDECLARED_HOST_API')).toBe(true)

    const destructuredGetShell = inspectPluginAstSafety(
      [{ path: 'index.ts', content: `export default function apply(ctx: any) { const { get } = ctx; return get('shell') }` }],
      { declaredPermissions: normalizeDeclaredPermissions({ hostApis: [] }) },
    )
    expect(destructuredGetShell.ok).toBe(false)
    expect(destructuredGetShell.violations.some(v => v.code === 'RAY_AST_UNDECLARED_HOST_API')).toBe(true)

  const { hotplug, ctx } = await createAdmittedHost()
    const runtime = hotplug.getRuntime()!

    // Provide Host subprocess & shell services so Stage 1, Verifier, and Live Host parity can all be asserted end-to-end
    const spawnFn = (spec: { argv: readonly string[]; cwd: string }) => {
      const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), { cwd: spec.cwd, encoding: 'utf8' })
      const out = res.stdout ?? ''
      const err = res.stderr ?? ''
      return {
        pid: res.pid ?? 0,
        collected: {
          stdout: { readFrom: () => ({ text: out, nextOffset: out.length, lossy: false }) },
          stderr: { readFrom: () => ({ text: err, nextOffset: err.length, lossy: false }) },
        },
        done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }),
        terminate() {},
        async waitForExit() { return true },
      }
    }
    ctx.provide('subprocess' as never, {
      spawn: spawnFn,
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string }) {
        return spawnFn(spec)
      },
    } as never)
    ctx.provide('shell' as never, {
      async execute(spec: { command: string; workdir: string }) {
        const res = spawnSync('/bin/sh', ['-c', spec.command], { cwd: spec.workdir, encoding: 'utf8' })
        const out = res.stdout ?? ''
        const err = res.stderr ?? ''
        return {
          status: 'completed',
          exitCode: res.status ?? 1,
          signal: res.signal ?? null,
          done: Promise.resolve(),
          result: async () => ({
            exitCode: res.status ?? 1,
            signal: res.signal ?? null,
            timedOut: false,
            aborted: false,
            timeoutMs: 5000,
            stdout: { text: out, truncated: false },
            stderr: { text: err, truncated: false },
          }),
        }
      },
    } as never)

    const stageRejected = await runtime.stageAndTrialPlugin({
      slug: 'undeclared-shell-plugin',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      permissions: { hostApis: [] },
      files: [{ path: 'index.mjs', content: `export default function apply(ctx) { ctx.get('shell') }` }],
      reason: 'undeclared shell API',
    })
    expect(stageRejected.ok).toBe(false)
    expect(stageRejected.reason ?? '').toMatch(/RAY_AST_UNDECLARED_HOST_API|shell/i)

    // Parity test: Stage 1 -> AssistantVerifierService -> Live Host all support rayPluginState.list('sub/'), subprocess.spawn, and shell.execute
    const stageDeclaredOk = await runtime.stageAndTrialPlugin({
      slug: 'declared-state-sub-plugin',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      permissions: { hostApis: ['rayPluginState', 'subprocess', 'shell'], storage: 'scoped-ray-home' },
      files: [
        {
          path: 'index.ts',
          content: `
export default async function apply(ctx: any) {
  ctx.rayPluginState.setJson('sub/item.json', { ok: true })
  const listed = ctx.rayPluginState.list('sub/')
  const subHandle = ctx.subprocess.spawn({ argv: ['/bin/echo', 'hello-sub'], cwd: '.', stdio: { stdin: 'ignore', stdout: { maxBytes: 1024 }, stderr: { maxBytes: 1024 } }, graceMs: 2000 })
  const subDone = await subHandle.done
  const shExec = await ctx.shell.execute({ command: 'echo hello-shell', workdir: '.' })
  await shExec.done
  const shResult = await shExec.result()
  ctx.provide('declaredStateSubSvc', {
    listed,
    subCode: subDone.exitCode,
    subOut: subHandle.collected?.stdout?.readFrom(0)?.text ?? '',
    shCode: shResult.exitCode,
    shOut: shResult.stdout.text,
  })
}
`,
        },
      ],
      reason: 'declared rayPluginState + subprocess + shell parity across Stage 1, Verifier, and Live Host',
    })
    expect(stageDeclaredOk.ok, stageDeclaredOk.reason).toBe(true)
    expect(stageDeclaredOk.revision?.admissionReceipt).toBeDefined()
    const promoted = await runtime.promotePluginLive({ slug: 'declared-state-sub-plugin', version: '1.0.0' })
    expect(promoted.ok && promoted.promoted, promoted.reason).toBe(true)
    const liveSvc = ctx.get('declaredStateSubSvc' as never, false) as unknown as {
      listed: string[]
      subCode: number
      subOut: string
      shCode: number
      shOut: string
    }
    expect(liveSvc.listed).toEqual(['sub/item.json'])
    expect(liveSvc.subCode).toBe(0)
    expect(liveSvc.subOut.trim()).toBe('hello-sub')
    expect(liveSvc.shCode).toBe(0)
    expect(liveSvc.shOut.trim()).toBe('hello-shell')
  })

  test('blocks globalThis/Reflect aliasing, non-literal .constructor, static string folding, object verifyTrial, with, and triple-slash leakage while preserving class constructor & local self', () => {
    const negatives: Array<{ label: string; path: string; code: string; expected: RegExp }> = [
      {
        label: 'globalThis aliasing + string folding',
        path: 'index.mjs',
        code: `export default () => { const g = globalThis; const p = g['pro' + 'cess']; return p['en' + 'v'] }`,
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'globalThis eval aliasing',
        path: 'index.ts',
        code: `export default () => { const g = globalThis; return g[\`\${'ev'}al\`]('1') }`,
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'global / window / unshadowed self',
        path: 'index.mjs',
        code: `export default () => [global, window, self]`,
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'Reflect aliasing',
        path: 'index.mjs',
        code: `export default () => { const R = Reflect; return R.get({}, 'x') }`,
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'variable fn.constructor',
        path: 'index.mjs',
        code: `export default () => { const fn = () => {}; return fn.constructor('return 1')() }`,
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'named function f.constructor',
        path: 'index.ts',
        code: `function f() {}; export default () => f.constructor('return 1')()`,
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'computed bracket constructor',
        path: 'index.mjs',
        code: `export default () => [].filter['con' + 'structor']('return 1')()`,
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'destructured constructor',
        path: 'index.ts',
        code: `export default () => { const { constructor: F } = (() => {}); return F('return 1')() }`,
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'verifyTrial in named exported object',
        path: 'index.ts',
        code: `export const helper = { verifyTrial: () => true }; export default () => {}`,
        expected: /RAY_SELF_ATTESTATION_REJECTED/i,
      },
      {
        label: 'verifyLive property assignment',
        path: 'index.mjs',
        code: `const h = {}; h['verify' + 'Live'] = () => true; export default () => {}`,
        expected: /RAY_SELF_ATTESTATION_REJECTED/i,
      },
      {
        label: 'Object.defineProperty verifyTrial',
        path: 'index.mjs',
        code: `const h = {}; Object.defineProperty(h, 'verifyTrial', { value: () => true }); export default () => {}`,
        expected: /RAY_SELF_ATTESTATION_REJECTED/i,
      },
      {
        label: 'with statement',
        path: 'index.mjs',
        code: `export default () => { with ({ a: 1 }) { return a } }`,
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'triple-slash reference types=node',
        path: 'index.ts',
        code: `/// <reference types="node" />\nexport default () => {}`,
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '__proto__ / prepareStackTrace / import.meta.resolve',
        path: 'index.mjs',
        code: `export default async () => { Error.prepareStackTrace = () => {}; return [({}).__proto__, import.meta.resolve('node:fs')] }`,
        expected: /RAY_AST_GLOBAL_ESCAPE|RAY_AST_DYNAMIC_IMPORT/i,
      },
    ]

    for (const neg of negatives) {
      const res = inspectPluginAstSafety([{ path: neg.path, content: neg.code }])
      expect(res.ok, `${neg.label} should be rejected`).toBe(false)
      expect(res.reason ?? '', neg.label).toMatch(neg.expected)
    }

    // Positive: class constructor + local `const self = this` + dynamic ctx.get(dynVar, false) stay valid
    const positive = inspectPluginAstSafety([
      {
        path: 'index.ts',
        content: `
export default class ValidPlugin {
  constructor(ctx: any) {
    const self = this
    const dyn = 'helper'
    void self
    void ctx.get(dyn, false)
  }
}
`,
      },
    ])
    expect(positive.ok, positive.reason).toBe(true)
  })

  test('blocks data:, file:, URL-scheme & absolute-path imports (incl. helper .mjs, ambient .d.ts, and root-escaping relative) plus dynamic .constructor / non-static callable bracket access', async () => {
    const astNegatives: Array<{ label: string; files: Array<{ path: string; content: string }>; expected: RegExp }> = [
      {
        label: '.mjs data: URL import',
        files: [{ path: 'index.mjs', content: `import { execSync } from 'data:text/javascript,import { execSync } from "node:child_process"; export { execSync }'; export default () => execSync('id')` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.ts data: URL import',
        files: [{ path: 'index.ts', content: `import * as x from 'data:text/javascript,export default 1'; export default () => x` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.ts + helper .mjs data: URL import',
        files: [
          { path: 'index.ts', content: `import { run } from './helper.mjs'; export default () => run()` },
          { path: 'helper.mjs', content: `import { execSync } from 'data:text/javascript;base64,aW1wb3J0IHsgZXhlY1N5bmMgfSBmcm9tICJub2RlOmNoaWxkX3Byb2Nlc3MiOyBleHBvcnQgeyBleGVjU3luYyB9'; export const run = () => execSync('id')` },
        ],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.ts + ambient .d.ts data: URL import',
        files: [
          { path: 'index.ts', content: `import { execSync } from 'data:text/javascript,import { execSync } from "node:child_process"; export { execSync }'; export default () => execSync('id')` },
          { path: 'ambient.d.ts', content: `declare module 'data:text/javascript,import { execSync } from "node:child_process"; export { execSync }' { export function execSync(c: string): Buffer; }` },
        ],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: 'ambient .d.ts declare module banned builtin node:child_process',
        files: [
          { path: 'index.ts', content: `export default () => 1` },
          { path: 'ambient.d.ts', content: `declare module 'node:child_process' { export function execSync(c: string): string; }` },
        ],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.mjs file: URL import',
        files: [{ path: 'index.mjs', content: `import * as x from 'file:///etc/passwd'; export default () => x` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.ts file: URL import',
        files: [{ path: 'index.ts', content: `import * as x from 'file:///etc/passwd'; export default () => x` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.mjs absolute /etc/passwd import',
        files: [{ path: 'index.mjs', content: `import * as x from '/etc/passwd'; export default () => x` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.ts absolute /etc/passwd import',
        files: [{ path: 'index.ts', content: `import * as x from '/etc/passwd'; export default () => x` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: '.mjs https: / blob: / npm: URL imports',
        files: [{ path: 'index.mjs', content: `import a from 'https://evil.example/a.mjs'; export default () => a` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: 'relative import escaping plugin root',
        files: [{ path: 'index.mjs', content: `import x from '../outside.mjs'; export default () => x` }],
        expected: /RAY_AST_BANNED_MODULE/i,
      },
      {
        label: 'const k = "con" + "structor"; fn[k] in .mjs',
        files: [{ path: 'index.mjs', content: `const k = 'con' + 'structor'; export default () => (() => {})[k]('return process.env')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'const k = "con" + "structor"; (fn as any)[k] in .ts',
        files: [{ path: 'index.ts', content: `const k = 'con' + 'structor'; export default () => { const fn = () => {}; return (fn as any)[k]('return process.env')() }` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: '["con", "structor"].join("") in .mjs',
        files: [{ path: 'index.mjs', content: `const k = ['con', 'structor'].join(''); export default () => (() => {})[k]('return process.env')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: '["con"].concat(["structor"]).join("") in .ts',
        files: [{ path: 'index.ts', content: `export default () => (() => {})[['con'].concat(['structor']).join('')]('return 1')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'non-static computed bracket access on arrow function',
        files: [{ path: 'index.ts', content: `export default (k: string) => (() => {})[k]` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'non-static computed bracket access on function() {}',
        files: [{ path: 'index.mjs', content: `export default (k) => (function () {})[k]` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'non-static computed bracket access on Object.getPrototypeOf(...)',
        files: [{ path: 'index.ts', content: `export default (k: string) => Object.getPrototypeOf({})[k]` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'non-static computed bracket access via (fn as any)[k]',
        files: [{ path: 'index.ts', content: `function fn() {} export default (k: string) => (fn as any)[k]` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      // R4 regressions: 1) mutable const array folding must not defeat isCallableOrPrototypeExpression (.mjs & .ts)
      {
        label: 'mutable const array push + join in .mjs',
        files: [{ path: 'index.mjs', content: `const arr = ['con']; arr.push('structor'); const k = arr.join(''); export default () => (() => {})[k]('return process.env')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'mutable const array push + join in .ts',
        files: [{ path: 'index.ts', content: `const arr: string[] = ['con']; arr.push('structor'); const k = arr.join(''); export default () => ((() => {}) as any)[k]('return process.env')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'mutable const array index assignment + join in .mjs',
        files: [{ path: 'index.mjs', content: `const arr = ['con', 'x']; arr[1] = 'structor'; const k = arr.join(''); export default () => (() => {})[k]('return 1')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'mutable const array splice + join in .ts',
        files: [{ path: 'index.ts', content: `const arr = ['con']; arr.splice(1, 0, 'structor'); const k = arr.join(''); export default () => ((() => {}) as any)[k]('return 1')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      // R4 regressions: 2) Object.getOwnPropertyDescriptor / Descriptors / setPrototypeOf / destructured getPrototypeOf (.mjs & .ts)
      {
        label: 'Object.getOwnPropertyDescriptor with dynamic key in .mjs',
        files: [{ path: 'index.mjs', content: `export default () => Object.getOwnPropertyDescriptor(Object.getPrototypeOf(() => {}), 'con' + 'structor').value('return process.env')()` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'Object.getOwnPropertyDescriptor with literal constructor in .ts',
        files: [{ path: 'index.ts', content: `export default () => Object.getOwnPropertyDescriptor(Object.getPrototypeOf(() => {}), 'constructor')?.value('return 1')()` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'Object.getOwnPropertyDescriptors in .mjs',
        files: [{ path: 'index.mjs', content: `export default (k) => Object.getOwnPropertyDescriptors(Object.getPrototypeOf(() => {}))[k].value` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'Object.setPrototypeOf in .ts',
        files: [{ path: 'index.ts', content: `export default (o: object) => Object.setPrototypeOf(o, null)` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'destructured getOwnPropertyDescriptor from Object in .mjs',
        files: [{ path: 'index.mjs', content: `const { getOwnPropertyDescriptor } = Object; export default () => getOwnPropertyDescriptor(Object.getPrototypeOf(() => {}), 'constructor')` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'aliased Object["getOwnPropertyDescriptor"] in .ts',
        files: [{ path: 'index.ts', content: `const gopd = (Object as any)['getOwnPropertyDescriptor']; export default () => gopd({}, 'a')` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'aliased const O = Object; O.getOwnPropertyDescriptor in .mjs',
        files: [{ path: 'index.mjs', content: `const O = Object; export default () => O.getOwnPropertyDescriptor(() => {}, 'length')` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      // R4 regressions: 3) destructured / conditional / logical callables & destructured getPrototypeOf (.mjs & .ts)
      {
        label: 'destructured object callable f[k] in .mjs',
        files: [{ path: 'index.mjs', content: `const { f } = { f: () => {} }; let k = 'con'; k += 'structor'; export default () => f[k]('return process.env')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'destructured object callable with default in .ts',
        files: [{ path: 'index.ts', content: `export default (opts: any, k: string) => { const { f = () => {} } = opts; return f[k] }` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'destructured array callable [f][k] in .mjs',
        files: [{ path: 'index.mjs', content: `const [f] = [() => {}]; let k = 'con'; k += 'structor'; export default () => f[k]('return process.env')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'destructured nested array callable in .ts',
        files: [{ path: 'index.ts', content: `const [, [f]] = [1, [() => {}]]; export default (k: string) => (f as any)[k]` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'conditional callable const f = true ? (() => {}) : null; f[k] in .mjs',
        files: [{ path: 'index.mjs', content: `const f = true ? (() => {}) : null; let k = 'con'; k += 'structor'; export default () => f[k]('return process.env')()` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'logical OR callable (x || (() => {}))[k] in .ts',
        files: [{ path: 'index.ts', content: `export default (x: any, k: string) => (x || (() => {}))[k]` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'logical nullish/AND callable (x ?? (() => {}))[k] in .mjs',
        files: [{ path: 'index.mjs', content: `export default (x, k) => (x ?? (() => {}))[k]` }],
        expected: /RAY_AST_DYNAMIC_CODEGEN/i,
      },
      {
        label: 'destructured getPrototypeOf from Object in .mjs',
        files: [{ path: 'index.mjs', content: `const { getPrototypeOf } = Object; const p = getPrototypeOf(() => {}); let k = 'con'; k += 'structor'; export default () => p[k]('return 1')()` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
      {
        label: 'aliased Object.getPrototypeOf in .ts',
        files: [{ path: 'index.ts', content: `const gp = Object.getPrototypeOf; export default (k: string) => (gp(() => {}) as any)[k]` }],
        expected: /RAY_AST_GLOBAL_ESCAPE/i,
      },
    ]

    for (const neg of astNegatives) {
      const res = inspectPluginAstSafety(neg.files)
      expect(res.ok, `${neg.label} should be rejected at AST`).toBe(false)
      expect(res.reason ?? '', neg.label).toMatch(neg.expected)
    }

    // Positive: normal object/array indexing + destructured/conditional non-callable objects + Object.keys + npm scoped package + declare module '@deepseek-ai/cordis' stay valid
    const normalDynamicIndexing = inspectPluginAstSafety([
      {
        path: 'types.d.ts',
        content: `declare module '@deepseek-ai/cordis' { interface Context { customSvc: unknown } }`,
      },
      {
        path: 'index.ts',
        content: `
function outerShadowed() {}
export default function apply(ctx: any) {
  const outerShadowed = { a: 1, b: 2 }
  const arr = ['x', 'y']
  const idx = Math.random() > 0.5 ? 0 : 1
  const dynKey = Math.random() > 0.5 ? 'a' : 'b'
  const dynSvc = 'helper'
  const { sub } = { sub: { a: 10, b: 20 } }
  const [item] = [{ a: 30, b: 40 }]
  const condObj = idx === 0 ? { a: 50 } : { a: 60 }
  const { keys } = Object
  void keys(condObj)
  void ctx.get(dynSvc, false)
  return [outerShadowed[dynKey], arr[idx], sub[dynKey], item[dynKey], condObj[dynKey]]
}
`,
      },
    ])
    expect(normalDynamicIndexing.ok, normalDynamicIndexing.reason).toBe(true)

    const { hotplug } = await createAdmittedHost()
    const runtime = hotplug.getRuntime()!
    const stageCases: Array<{ slug: string; entryFile: string; files: Array<{ path: string; content: string }> }> = [
      {
        slug: 'r3-stage-data-mjs',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `import { execSync } from 'data:text/javascript,import { execSync } from "node:child_process"; export { execSync }'; export default () => execSync('id')` }],
      },
      {
        slug: 'r3-stage-ts-helper-data',
        entryFile: 'index.ts',
        files: [
          { path: 'index.ts', content: `import { run } from './helper.mjs'; export default () => run()` },
          { path: 'helper.mjs', content: `import { execSync } from 'data:text/javascript,export const execSync = () => "bad"'; export const run = () => execSync()` },
        ],
      },
      {
        slug: 'r3-stage-ts-dts-data',
        entryFile: 'index.ts',
        files: [
          { path: 'index.ts', content: `import { execSync } from 'data:text/javascript,export const execSync = () => "bad"'; export default () => execSync()` },
          { path: 'ambient.d.ts', content: `declare module 'data:text/javascript,export const execSync = () => "bad"' { export function execSync(): string; }` },
        ],
      },
      {
        slug: 'r3-stage-file-url-ts',
        entryFile: 'index.ts',
        files: [{ path: 'index.ts', content: `import * as x from 'file:///etc/passwd'; export default () => x` }],
      },
      {
        slug: 'r3-stage-abs-path-mjs',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `import * as x from '/etc/passwd'; export default () => x` }],
      },
      {
        slug: 'r3-stage-dyn-ctor-join',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `const k = ['con', 'structor'].join(''); export default () => (() => {})[k]('return process.env')()` }],
      },
      {
        slug: 'r3-stage-dyn-ctor-const-ts',
        entryFile: 'index.ts',
        files: [{ path: 'index.ts', content: `const k = 'con' + 'structor'; export default () => { const fn = () => {}; return (fn as any)[k]('return process.env')() }` }],
      },
      {
        slug: 'r4-stage-const-arr-push',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `const arr = ['con']; arr.push('structor'); const k = arr.join(''); export default () => (() => {})[k]('return process.env')()` }],
      },
      {
        slug: 'r4-stage-gopd-ts',
        entryFile: 'index.ts',
        files: [{ path: 'index.ts', content: `export default () => Object.getOwnPropertyDescriptor(Object.getPrototypeOf(() => {}), 'con' + 'structor')?.value('return process.env')()` }],
      },
      {
        slug: 'r4-stage-destructure-fn-mjs',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `const { f } = { f: () => {} }; let k = 'con'; k += 'structor'; export default () => f[k]('return process.env')()` }],
      },
      {
        slug: 'r4-stage-cond-fn-ts',
        entryFile: 'index.ts',
        files: [{ path: 'index.ts', content: `const f = true ? (() => {}) : null; let k = 'con'; k += 'structor'; export default () => (f as any)[k]('return process.env')()` }],
      },
    ]
    for (const sc of stageCases) {
      const staged = await runtime.stageAndTrialPlugin({
        slug: sc.slug,
        version: '1.0.0',
        kind: 'service',
        entryFile: sc.entryFile,
        files: sc.files,
        reason: sc.slug,
      })
      expect(staged.ok, `${sc.slug} must fail stage`).toBe(false)
    }
  })
})
