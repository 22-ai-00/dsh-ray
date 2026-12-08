import { execFileSync } from 'node:child_process'
import { cpSync, mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync } from 'node:fs'
import { mkdtemp, mkdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import { isMap, isSeq, parseDocument, type YAMLSeq } from 'yaml'
import { pairPrincipalLocally } from '@dsh-ray/assistant-delivery'
import { configureWebOwner, prepareWebOwnerProfile, type WebOwnerSetupInput } from '../src/setup.js'
import { withinDshOrRayHome } from '../src/host-dsh.js'

const roots: string[] = []
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))) })
async function fixture(opts?: { rayHome?: string | false | null }) {
  const dshHome = await mkdtemp(join(tmpdir(), 'web-owner-setup-')); roots.push(dshHome)
  const input: WebOwnerSetupInput = { dshHome, profile: 'web', workspace: join(dshHome, 'workspace'), preset: 'standard' }
  const directory = join(dshHome, 'profiles', 'web'); await mkdir(directory, { recursive: true })
  const bundles = await Promise.all(['personal-assistant', 'assistant-delivery'].map(async slug => {
    const text = await readFile(new URL(`../../${slug}/cordis.patch.yml`, import.meta.url), 'utf8')
    const doc = parseDocument(text, { customTags: [{ tag: 'tag:yaml.org,2002:js', resolve: (value: string) => value }] })
    // Extract the actual published row without evaluating its tagged path expressions.
    const rows = doc.toJS() as Array<{ insert?: unknown[] }>
    const index = rows.findIndex(row => row.insert !== undefined)
    const node = doc.getIn([index, 'insert', 0], true)
    if (slug === 'personal-assistant' && opts?.rayHome !== null) {
      const rayHomeValue = opts?.rayHome === undefined ? join(dshHome, '.ray') : opts.rayHome
      ;(node as any).setIn(['config', 'assistantPolicy', 'rayHome'], rayHomeValue)
    }
    const exported = parseDocument('[]')
    if (isSeq(exported.contents)) exported.contents.flow = false
    exported.add(node)
    return exported.toString()
  }))
  const effective = bundles.join('\n') + '\n- id: dsh-ray-assistant-goals\n  name: "@dsh-ray/assistant-goals"\n- id: dsh-ray-assistant-web-owner\n  name: "@dsh-ray/assistant-web-owner"\n'
  return { input, effective, path: join(directory, 'cordis.patch.yml') }
}
function ownerRows(path: string): unknown[] {
  const db = new DatabaseSync(path, { readOnly: true })
  try { return db.prepare('SELECT * FROM delivery_principals').all() } finally { db.close() }
}

describe('local Web owner profile setup', () => {
  test('materializes real bundle defaults, preserves tags/custom rules and is byte-idempotent', async () => {
    const { input, effective, path } = await fixture()
    const source = '# Preserve me\n- id: custom\n  name: local-plugin\n  config:\n    expression: !!js dshHomePath("custom")\n'
    await writeFile(path, source)
    const plan = prepareWebOwnerProfile(input, source, effective)
    expect(plan.patch).toContain('!!js')
    expect(plan.patch).toContain('personalMemory:')
    expect(plan.patch).toContain('assistantAutomations:')
    expect(plan.patch).toContain('dsh-ray-foreground-capability-*')
    expect(plan.patch).toContain('web/web/local/operator')
    expect(plan.patch).toContain('# Preserve me')
    expect(plan.patch).toContain(`defaultWorkspace: ${input.workspace}`)
    expect(plan.patch).not.toContain(`defaultWorkspace: !!js ${input.workspace}`)
    await configureWebOwner(input, effective)
    const first = await readFile(path, 'utf8')
    const owner = ownerRows(plan.databasePath)
    expect(owner).toHaveLength(1)
    await configureWebOwner(input, first)
    expect(await readFile(path, 'utf8')).toBe(first)
    expect(ownerRows(plan.databasePath)).toEqual(owner)
    expect((await stat(path)).mode & 0o777).toBe(0o600)
    expect(await readFile(join(input.dshHome, 'settings.yaml'), 'utf8').catch(() => undefined)).toBeUndefined()
  })
  test('does not rotate another owner or replace the original profile', async () => {
    const { input, effective, path } = await fixture()
    const source = '# original\n[]\n'; await writeFile(path, source)
    const plan = prepareWebOwnerProfile(input, source, effective)
    pairPrincipalLocally({ databasePath: plan.databasePath, principal: { channel: 'lark', account: 'bot', tenant: 'tenant', user: 'owner' } })
    const before = ownerRows(plan.databasePath)
    await expect(configureWebOwner(input, effective)).rejects.toThrow()
    expect(ownerRows(plan.databasePath)).toEqual(before)
    expect(await readFile(path, 'utf8')).toBe(source)
  })
  test('preserves explicit rules and rejects a changed managed grant or owner scope', async () => {
    const { input, effective } = await fixture()
    const configured = prepareWebOwnerProfile(input, '[]', effective).patch
    const doc = parseDocument(configured)
    const rows = doc.toJS() as Array<{ id: string }>
    const i = rows.findIndex(row => row.id === 'dsh-ray-personal-assistant')
    doc.addIn([i, 'config', 'assistantPolicy', 'rules'], { id: 'custom-deny', effect: 'deny' })
    const custom = doc.toString()
    expect(prepareWebOwnerProfile(input, custom, custom).patch).toContain('custom-deny')
    expect(() => prepareWebOwnerProfile({ ...input, workspace: join(input.dshHome, 'other') }, configured, configured)).toThrow('scope')
    const rules = doc.getIn([i, 'config', 'assistantPolicy', 'rules']) as YAMLSeq
    const webCapIndex = rules.items.findIndex(item => isMap(item) && item.get('id') === 'dsh-ray-web-web-capability')
    expect(webCapIndex).toBeGreaterThanOrEqual(0)
    doc.setIn([i, 'config', 'assistantPolicy', 'rules', webCapIndex, 'effect'], 'deny')
    expect(() => prepareWebOwnerProfile(input, doc.toString(), configured)).toThrow('customized')
  })
  test('rejects duplicate, missing or disabled bundles before writing or pairing', async () => {
    const { input, effective, path } = await fixture()
    await expect(configureWebOwner(input, effective + '\n- id: dsh-ray-assistant-goals\n')).rejects.toThrow('duplicate')
    await expect(configureWebOwner(input, '[]')).rejects.toThrow('install')
    const disabled = effective.replace('id: dsh-ray-assistant-goals', 'id: dsh-ray-assistant-goals\n  disabled: true')
    await expect(configureWebOwner(input, disabled)).rejects.toThrow('disabled')
    expect(await readFile(path, 'utf8').catch(() => undefined)).toBeUndefined()
  })
  test('does not evaluate arbitrary tagged database expressions', async () => {
    const { input, effective } = await fixture()
    const bad = effective.replace("defaultWorkspace: !!js dshHomePath('assistant-workspace')", "databasePath: !!js process.exit(99)\n    defaultWorkspace: !!js dshHomePath('assistant-workspace')")
    expect(() => prepareWebOwnerProfile(input, '[]', bad)).toThrow('literal path')
  })
  test('refuses a second setup lock and symlinked profile patch', async () => {
    const { input, effective, path } = await fixture()
    const lock = join(input.dshHome, 'profiles', input.profile, '.assistant-web-owner-setup.lock')
    await mkdir(lock)
    await expect(configureWebOwner(input, effective)).rejects.toThrow('lock')
    await rm(lock, { recursive: true })
    const other = join(input.dshHome, 'other.yml'); await writeFile(other, '[]')
    await symlink(other, path)
    await expect(configureWebOwner(input, effective)).rejects.toThrow('symlink')
    expect(await readFile(other, 'utf8')).toBe('[]')
  })

  test('scopes inherited global ~/.dsh SQLite defaults for goals, proactive, dreaming, and growth usage under $DSH_HOME without enabling dreaming', async () => {
    const { input, effective } = await fixture({ rayHome: false })
    const fakeHome = await mkdtemp(join(tmpdir(), 'web-owner-user-home-')); roots.push(fakeHome)
    const fakeDshGlobal = join(fakeHome, '.dsh'); await mkdir(fakeDshGlobal, { recursive: true })
    const withGlobalDefaults = effective
      .replace(
        '- id: dsh-ray-assistant-goals\n  name: "@dsh-ray/assistant-goals"\n',
        `- id: dsh-ray-assistant-goals\n  name: "@dsh-ray/assistant-goals"\n  config:\n    databasePath: ${join(fakeDshGlobal, 'assistant-goals.sqlite')}\n`,
      ) + [
      '- id: dsh-ray-assistant-proactive',
      '  name: "@dsh-ray/assistant-proactive"',
      '  config:',
      `    databasePath: ${join(fakeDshGlobal, 'assistant-proactive.sqlite')}`,
      '- id: dsh-ray-assistant-dreaming',
      '  name: "@dsh-ray/assistant-dreaming"',
      '  config: {}',
      '- id: dsh-ray-assistant-memory-learning',
      '  name: "@dsh-ray/assistant-memory-learning"',
      '  disabled: true',
      '  config: {}',
      '- id: dsh-ray-assistant-growth-driver',
      '  name: "@dsh-ray/assistant-growth-driver"',
      '  config:',
      '    usageLearning:',
      '      enabled: true',
      `      databasePath: ${join(fakeDshGlobal, 'assistant-growth-driver.sqlite')}`,
      '',
    ].join('\n')

    const savedHome = process.env.HOME
    process.env.HOME = fakeHome
    try {
      const plan = prepareWebOwnerProfile(input, '[]', withGlobalDefaults)
      const rows = parseDocument(plan.patch, { customTags: [{ tag: 'tag:yaml.org,2002:js', resolve: (v: string) => v }] }).toJS() as Array<{ id: string; config?: Record<string, any> }>
      const cfg = (id: string) => rows.find(r => r.id === id)?.config
      expect(cfg('dsh-ray-assistant-goals')?.databasePath).toBe(join(input.dshHome, 'assistant-goals', 'web.sqlite'))
      expect(cfg('dsh-ray-assistant-proactive')?.databasePath).toBe(join(input.dshHome, 'assistant-proactive', 'web.sqlite'))
      expect(cfg('dsh-ray-assistant-dreaming')).toEqual({ databasePath: join(input.dshHome, 'assistant-dreaming', 'web.sqlite') })
      expect(cfg('dsh-ray-assistant-dreaming')?.enabled).toBeUndefined()
      expect(rows.some(r => r.id === 'dsh-ray-assistant-memory-learning')).toBe(false)
      expect(cfg('dsh-ray-assistant-growth-driver')?.usageLearning?.databasePath).toBe(join(input.dshHome, 'assistant-growth-driver', 'web-usage.sqlite'))

      // Byte-idempotent on second pass against the configured output.
      expect(prepareWebOwnerProfile(input, plan.patch, plan.patch).patch).toBe(plan.patch)

      // Fails closed if inherited global SQLite state already exists outside $DSH_HOME.
      await writeFile(join(fakeDshGlobal, 'assistant-goals.sqlite'), 'state')
      expect(() => prepareWebOwnerProfile(input, '[]', withGlobalDefaults)).toThrow(/offline migration/u)

      // Fails closed if explicit databasePath escapes $DSH_HOME.
      const escapedPatch = `- id: dsh-ray-assistant-proactive\n  config:\n    databasePath: /outside/proactive.sqlite\n`
      expect(() => prepareWebOwnerProfile(input, escapedPatch, withGlobalDefaults.replace(join(fakeDshGlobal, 'assistant-goals.sqlite'), join(input.dshHome, 'goals.sqlite'))))
        .toThrow(/within DSH_HOME/u)
    } finally {
      if (savedHome === undefined) delete process.env.HOME
      else process.env.HOME = savedHome
    }
  })

  test('scopes assistant-association databasePath under $DSH_HOME, preserves explicit/valid paths, rejects escapes, and is byte-idempotent', async () => {
    const { input, effective } = await fixture({ rayHome: false })
    const fakeHome = await mkdtemp(join(tmpdir(), 'web-owner-assoc-home-')); roots.push(fakeHome)
    const fakeDshGlobal = join(fakeHome, '.dsh'); await mkdir(fakeDshGlobal, { recursive: true })
    const savedHome = process.env.HOME
    process.env.HOME = fakeHome
    try {
      const assocNoDbEffective = effective + [
        '- id: dsh-ray-assistant-association',
        '  name: "@dsh-ray/assistant-association"',
        '  config:',
        '    enabled: true',
        '',
      ].join('\n')
      const planMissing = prepareWebOwnerProfile(input, '[]', assocNoDbEffective)
      const rowsMissing = parseDocument(planMissing.patch, { customTags: [{ tag: 'tag:yaml.org,2002:js', resolve: (v: string) => v }] }).toJS() as Array<{ id: string; config?: Record<string, any> }>
      expect(rowsMissing.find(r => r.id === 'dsh-ray-assistant-association')?.config?.databasePath)
        .toBe(join(input.dshHome, 'assistant-association', 'web.sqlite'))
      expect(prepareWebOwnerProfile(input, planMissing.patch, planMissing.patch).patch).toBe(planMissing.patch)

      const assocGlobalEffective = effective + [
        '- id: dsh-ray-assistant-association',
        '  name: "@dsh-ray/assistant-association"',
        '  config:',
        `    databasePath: ${join(fakeDshGlobal, 'assistant-association.sqlite')}`,
        '',
      ].join('\n')
      const planGlobal = prepareWebOwnerProfile(input, '[]', assocGlobalEffective)
      const rowsGlobal = parseDocument(planGlobal.patch, { customTags: [{ tag: 'tag:yaml.org,2002:js', resolve: (v: string) => v }] }).toJS() as Array<{ id: string; config?: Record<string, any> }>
      expect(rowsGlobal.find(r => r.id === 'dsh-ray-assistant-association')?.config?.databasePath)
        .toBe(join(input.dshHome, 'assistant-association', 'web.sqlite'))

      const explicitValidPath = join(input.dshHome, 'custom-assoc', 'custom.sqlite')
      const explicitSource = `- id: dsh-ray-assistant-association\n  name: "@dsh-ray/assistant-association"\n  config:\n    databasePath: ${explicitValidPath}\n`
      const planExplicit = prepareWebOwnerProfile(input, explicitSource, assocNoDbEffective)
      const rowsExplicit = parseDocument(planExplicit.patch, { customTags: [{ tag: 'tag:yaml.org,2002:js', resolve: (v: string) => v }] }).toJS() as Array<{ id: string; config?: Record<string, any> }>
      expect(rowsExplicit.find(r => r.id === 'dsh-ray-assistant-association')?.config?.databasePath).toBe(explicitValidPath)
      expect(prepareWebOwnerProfile(input, planExplicit.patch, planExplicit.patch).patch).toBe(planExplicit.patch)

      const escapedPatch = `- id: dsh-ray-assistant-association\n  config:\n    databasePath: /outside/assistant-association.sqlite\n`
      expect(() => prepareWebOwnerProfile(input, escapedPatch, assocNoDbEffective)).toThrow(/within DSH_HOME/u)
    } finally {
      if (savedHome === undefined) delete process.env.HOME
      else process.env.HOME = savedHome
    }
  })

  test('dsh-web-owner-setup --help links cleanly with only web-scenario dependencies', () => {
    const tmp = mkdtempSync(join(tmpdir(), 'web-owner-setup-web-only-'))
    try {
      const packageRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..')
      cpSync(join(packageRoot, 'package.json'), join(tmp, 'package.json'))
      cpSync(join(packageRoot, 'bin'), join(tmp, 'bin'), { recursive: true })
      cpSync(join(packageRoot, 'lib'), join(tmp, 'lib'), { recursive: true })
      const require = createRequire(join(packageRoot, 'package.json'))
      const nodeModules = join(tmp, 'node_modules')
      mkdirSync(join(nodeModules, '@deepseek-ai'), { recursive: true })
      mkdirSync(join(nodeModules, '@dsh-ray'), { recursive: true })
      for (const pkg of ['yaml', 'zod', '@deepseek-ai/schemastery', '@dsh-ray/assistant-delivery']) {
        symlinkSync(realpathSync(dirname(require.resolve(`${pkg}/package.json`))), join(nodeModules, pkg))
      }
      const stdout = execFileSync(process.execPath, [join(tmp, 'bin', 'dsh-web-owner-setup.js'), '--help'], {
        encoding: 'utf8',
        env: { ...process.env, NODE_PATH: '', NODE_OPTIONS: '' },
      })
      expect(stdout).toContain('Usage: dsh-web-owner-setup')
    } finally {
      rmSync(tmp, { recursive: true, force: true })
    }
  })

  test('withinDshOrRayHome accepts paths inside canonical $DSH_HOME or <rayHome> and fails closed outside both', async () => {
    const root = await mkdtemp(join(tmpdir(), 'web-owner-ray-bounds-')); roots.push(root)
    const dshHome = join(root, 'dsh')
    const rayHome = join(root, 'external-ray')
    const outside = join(root, 'outside')
    await mkdir(join(dshHome, 'state'), { recursive: true })
    await mkdir(join(rayHome, 'state', 'assistant-delivery'), { recursive: true })
    await mkdir(outside, { recursive: true })

    const fail = (message: string): never => { throw new Error(message) }
    expect(withinDshOrRayHome(join(dshHome, 'state', 'x.sqlite'), dshHome, rayHome, 'delivery db', fail))
      .toBe(realpathSync(join(dshHome, 'state')) + '/x.sqlite')
    expect(withinDshOrRayHome(join(rayHome, 'state', 'assistant-delivery', 'state.sqlite'), dshHome, rayHome, 'delivery db', fail))
      .toBe(realpathSync(join(rayHome, 'state', 'assistant-delivery')) + '/state.sqlite')
    expect(() => withinDshOrRayHome(join(outside, 'leak.sqlite'), dshHome, rayHome, 'delivery db', fail))
      .toThrow(/DSH_HOME|Ray Home|outside/u)
  })

  test('keeps omitted plugin DBs out of $DSH_HOME when Ray Home is active and rewrites inherited global ~/.dsh defaults to <rayHome>/state/*', async () => {
    const { input, effective } = await fixture()
    const rayHome = join(input.dshHome, '.ray')
    const fakeHome = await mkdtemp(join(tmpdir(), 'web-owner-ray-default-')); roots.push(fakeHome)
    const fakeDshGlobal = join(fakeHome, '.dsh'); await mkdir(fakeDshGlobal, { recursive: true })
    const savedHome = process.env.HOME
    process.env.HOME = fakeHome
    try {
      const withOmittedAndGlobal = effective + [
        '- id: dsh-ray-assistant-proactive',
        '  name: "@dsh-ray/assistant-proactive"',
        '  config:',
        `    databasePath: ${join(fakeDshGlobal, 'assistant-proactive.sqlite')}`,
        '- id: dsh-ray-assistant-dreaming',
        '  name: "@dsh-ray/assistant-dreaming"',
        '  config: {}',
        '- id: dsh-ray-assistant-work-items',
        '  name: "@dsh-ray/assistant-work-items"',
        '  config: {}',
        '- id: dsh-ray-assistant-growth-driver',
        '  name: "@dsh-ray/assistant-growth-driver"',
        '  config:',
        '    usageLearning:',
        '      enabled: true',
        `      databasePath: ${join(fakeDshGlobal, 'assistant-growth-driver.sqlite')}`,
        '',
      ].join('\n')
      const plan = prepareWebOwnerProfile(input, '[]', withOmittedAndGlobal)
      expect(plan.databasePath).toBe(join(rayHome, 'state', 'assistant-delivery', 'state.sqlite'))
      const rows = parseDocument(plan.patch, { customTags: [{ tag: 'tag:yaml.org,2002:js', resolve: (v: string) => v }] }).toJS() as Array<{ id: string; config?: Record<string, any> }>
      const cfg = (id: string) => rows.find(r => r.id === id)?.config
      expect(cfg('dsh-ray-assistant-goals')?.databasePath).toBeUndefined()
      expect(cfg('dsh-ray-assistant-dreaming')?.databasePath).toBeUndefined()
      expect(cfg('dsh-ray-assistant-work-items')?.databasePath).toBeUndefined()
      expect(cfg('dsh-ray-assistant-proactive')?.databasePath).toBe(join(rayHome, 'state', 'assistant-proactive', 'state.sqlite'))
      expect(cfg('dsh-ray-assistant-growth-driver')?.usageLearning?.databasePath).toBe(join(rayHome, 'state', 'assistant-growth-driver', 'usage.sqlite'))
    } finally {
      if (savedHome === undefined) delete process.env.HOME
      else process.env.HOME = savedHome
    }
  })

  test('prefers unmigrated $DSH_HOME/assistant-delivery/state.sqlite over implicit ~/.ray when databasePath and rayHome are omitted', async () => {
    const fakeHome = await mkdtemp(join(tmpdir(), 'web-owner-precedence-home-')); roots.push(fakeHome)
    const seededRayDb = join(fakeHome, '.ray', 'state', 'assistant-delivery', 'state.sqlite')
    await mkdir(dirname(seededRayDb), { recursive: true })
    await writeFile(seededRayDb, 'unrelated-ray-db')

    const { input, effective } = await fixture({ rayHome: null })
    const legacyDeliveryDb = join(input.dshHome, 'assistant-delivery', 'state.sqlite')
    await mkdir(dirname(legacyDeliveryDb), { recursive: true })
    await writeFile(legacyDeliveryDb, 'legacy-delivery-db')

    const savedHome = process.env.HOME
    const savedRayHome = process.env.RAY_HOME
    process.env.HOME = fakeHome
    delete process.env.RAY_HOME
    try {
      const legacyPlan = prepareWebOwnerProfile(input, '[]', effective)
      expect(legacyPlan.databasePath).toBe(legacyDeliveryDb)

      await rm(legacyDeliveryDb, { force: true })
      const freshPlan = prepareWebOwnerProfile(input, '[]', effective)
      expect(freshPlan.databasePath).toBe(seededRayDb)
    } finally {
      if (savedHome === undefined) delete process.env.HOME
      else process.env.HOME = savedHome
      if (savedRayHome === undefined) delete process.env.RAY_HOME
      else process.env.RAY_HOME = savedRayHome
    }
  })

  test('rejects leaf, dangling, and ancestor symlinked RAY_HOME and respects - insert: and top-level personal-assistant.config.rayHome', async () => {
    const root = await mkdtemp(join(tmpdir(), 'web-owner-ray-sym-')); roots.push(root)
    const outside = join(root, 'outside'); await mkdir(outside, { recursive: true })
    const leafSym = join(root, 'leaf-sym'); symlinkSync(outside, leafSym)
    const danglingLeaf = join(root, 'dangling-leaf'); symlinkSync(join(outside, 'missing'), danglingLeaf)
    const ancestorSym = join(root, 'ancestor-sym'); symlinkSync(outside, ancestorSym)

    const { input, effective } = await fixture({ rayHome: null })
    const savedRayHome = process.env.RAY_HOME
    try {
      for (const badRay of [leafSym, danglingLeaf, join(ancestorSym, '.ray'), 'relative/ray']) {
        process.env.RAY_HOME = badRay
        expect(() => prepareWebOwnerProfile(input, '[]', effective)).toThrow()
      }

      // - insert: wrapped assistant-policy with rayHome: false and top-level personal-assistant.config.rayHome: false
      delete process.env.RAY_HOME
      const insertPatch = [
        '- insert:',
        '    - id: dsh-ray-assistant-policy',
        '      name: "@dsh-ray/assistant-policy"',
        '      config:',
        '        rayHome: false',
        '',
      ].join('\n')
      const insertPlan = prepareWebOwnerProfile(input, insertPatch, effective)
      expect(insertPlan.databasePath).toBe(join(input.dshHome, 'assistant-delivery', 'state.sqlite'))

      const topLevelPatch = [
        '- id: dsh-ray-personal-assistant',
        '  name: "@dsh-ray/personal-assistant"',
        '  config:',
        '    rayHome: false',
        '',
      ].join('\n')
      const topPlan = prepareWebOwnerProfile(input, topLevelPatch, effective)
      expect(topPlan.databasePath).toBe(join(input.dshHome, 'assistant-delivery', 'state.sqlite'))
    } finally {
      if (savedRayHome === undefined) delete process.env.RAY_HOME
      else process.env.RAY_HOME = savedRayHome
    }
  })
})
