import { cp, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { afterEach, describe, expect, test } from 'vitest'

const sourceHelper = new URL('../scripts/install/lifecycle-config.mjs', import.meta.url)
const parserPackage = dirname(createRequire(import.meta.url).resolve('yaml/package.json'))
const roots: string[] = []

async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'dsh-lifecycle-host-parser-'))
  roots.push(root)
  const host = join(root, 'host', 'node_modules', '@deepseek-ai', 'dsh')
  const manager = join(host, 'node_modules', '@deepseek-ai', 'dsh-plugin-manager')
  const executable = join(host, 'lib', 'bin.js')
  const helper = join(root, 'remote', 'scripts', 'install', 'lifecycle-config.mjs')
  const home = join(root, 'home')
  await Promise.all([
    mkdir(dirname(executable), { recursive: true }),
    mkdir(join(manager, 'node_modules'), { recursive: true }),
    mkdir(dirname(helper), { recursive: true }),
    mkdir(join(home, 'state'), { recursive: true }),
  ])
  await cp(parserPackage, join(manager, 'node_modules', 'yaml'), { recursive: true })
  await writeFile(executable, '')
  await writeFile(join(host, 'package.json'), JSON.stringify({
    name: '@deepseek-ai/dsh', version: '0.2.0-rc.2', type: 'module',
    bin: { dsh: './lib/bin.js' },
    dependencies: { '@deepseek-ai/dsh-plugin-manager': '0.2.0-rc.2', 'js-yaml': '^4.2.0' },
  }))
  await writeFile(join(manager, 'package.json'), JSON.stringify({
    name: '@deepseek-ai/dsh-plugin-manager', version: '0.2.0-rc.2', type: 'module',
    dependencies: { yaml: '^2.9.0' },
  }))
  await cp(sourceHelper, helper)
  return { root, host, manager, executable, helper, home }
}

function run(input: Awaited<ReturnType<typeof fixture>>, source: string, extraEnv: Record<string, string> = {}) {
  const code = [
    "import { pathToFileURL } from 'node:url'",
    'const [helper, home, executable, source] = process.argv.slice(2)',
    'const { validateLifecycleConfig } = await import(pathToFileURL(helper).href)',
    'await validateLifecycleConfig(source, { dshHome: home, dshExecutable: executable })',
  ].join(';')
  return spawnSync(process.execPath, ['--input-type=module', '--eval', code, 'isolated-runner',
    input.helper, input.home, input.executable, source], {
    cwd: input.root,
    encoding: 'utf8',
    env: { PATH: dirname(process.execPath), ...extraEnv },
  })
}

afterEach(async () => {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('detached lifecycle YAML parser', () => {
  test('uses the exact DSH 0.2 Host declared parser closure without evaluating !!js', async () => {
    const input = await fixture()
    const source = "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n  config:\n    databasePath: !!js dshHomePath('state/policy.sqlite')\n"
    const accepted = run(input, source)
    expect(accepted.status, accepted.stderr).toBe(0)
    expect(accepted.stderr).toBe('')

    const rejectedExpression = run(input, source.replace("dshHomePath('state/policy.sqlite')", 'process.exit(7)'))
    expect(rejectedExpression.status).toBe(1)
    expect(rejectedExpression.stderr).toContain('only a non-empty relative dshHomePath expression is allowed')
    const rejectedEscape = run(input, source.replace("!!js dshHomePath('state/policy.sqlite')", join(input.root, 'outside.sqlite')))
    expect(rejectedEscape.status).toBe(1)
    expect(rejectedEscape.stderr).toContain('resolves outside canonical DSH_HOME')
  })

  test.each(['0.2.1-rc.2', '0.2.2-rc.1', '0.2.2-rc.3', '0.2.2-rc.5', '0.2.2-rc.6', '0.2.2', '0.2.3-rc.1', '0.2.3', '0.3.0-rc.2', '0.3.0'])('uses the %s Host parser from its matching plugin manager', async version => {
    const input = await fixture()
    for (const file of [join(input.host, 'package.json'), join(input.manager, 'package.json')]) {
      const manifest = JSON.parse(await readFile(file, 'utf8'))
      manifest.version = version
      if (manifest.dependencies?.['@deepseek-ai/dsh-plugin-manager']) {
        manifest.dependencies['@deepseek-ai/dsh-plugin-manager'] = version
      }
      await writeFile(file, JSON.stringify(manifest))
    }
    const result = run(input, "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n")
    expect(result.status, result.stderr).toBe(0)
  })

  test.each(['0.2.2-rc.4', '0.2.3-rc', '0.2.2-rc.a', '0.2.3-alpha.1', '0.2.2+build', '0.3.0-rc.1', '0.4.0'])('rejects unsupported Host %s even with matching plugin manager', async version => {
    const input = await fixture()
    for (const file of [join(input.host, 'package.json'), join(input.manager, 'package.json')]) {
      const manifest = JSON.parse(await readFile(file, 'utf8'))
      manifest.version = version
      if (manifest.dependencies?.['@deepseek-ai/dsh-plugin-manager']) {
        manifest.dependencies['@deepseek-ai/dsh-plugin-manager'] = version
      }
      await writeFile(file, JSON.stringify(manifest))
    }
    const result = run(input, "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n")
    expect(result.status).toBe(1)
    expect(result.stderr).toContain('canonical DSH executable')
  })

  test('rejects a mismatched Host or parser dependency rather than using ambient YAML', async () => {
    const input = await fixture()
    const source = "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n"
    await mkdir(join(input.root, 'remote', 'node_modules'), { recursive: true })
    await cp(parserPackage, join(input.root, 'remote', 'node_modules', 'yaml'), { recursive: true })
    const hostPath = join(input.host, 'package.json')
    const host = JSON.parse(await readFile(hostPath, 'utf8'))
    await writeFile(hostPath, JSON.stringify({ ...host, version: '0.2.0-rc.1' }))
    const wrongHost = run(input, source)
    expect(wrongHost.status).toBe(1)
    expect(wrongHost.stderr).toContain('canonical DSH executable')
    await writeFile(hostPath, JSON.stringify(host))

    const managerPath = join(input.manager, 'package.json')
    const manager = JSON.parse(await readFile(managerPath, 'utf8'))
    await writeFile(managerPath, JSON.stringify({ ...manager, version: '0.2.0-rc.1' }))
    const wrongManager = run(input, source)
    expect(wrongManager.status).toBe(1)
    expect(wrongManager.stderr).toContain('canonical DSH executable')

    await writeFile(managerPath, JSON.stringify({ ...manager, dependencies: {} }))
    const missingDeclaration = run(input, source)
    expect(missingDeclaration.status).toBe(1)
    expect(missingDeclaration.stderr).toContain('canonical DSH executable')
  })

  test('rejects NODE_PATH parser leakage outside the Host installation', async () => {
    const input = await fixture()
    const contaminant = join(input.root, 'contaminant')
    await mkdir(contaminant, { recursive: true })
    await cp(parserPackage, join(contaminant, 'yaml'), { recursive: true })
    await rm(join(input.manager, 'node_modules', 'yaml'), { recursive: true })
    const result = run(input, "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n", { NODE_PATH: contaminant })
    expect(result.status).toBe(1)
    expect(result.stderr).toContain('canonical DSH executable')

    const insideClosure = join(input.root, 'host', 'node_modules', 'contaminant')
    await mkdir(insideClosure, { recursive: true })
    await cp(parserPackage, join(insideClosure, 'yaml'), { recursive: true })
    const internalLeak = run(input, "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n", { NODE_PATH: insideClosure })
    expect(internalLeak.status).toBe(1)
    expect(internalLeak.stderr).toContain('canonical DSH executable')
  })

  test('retains canonical legacy Host direct-yaml fallback', async () => {
    const input = await fixture()
    const hostPath = join(input.host, 'package.json')
    const host = JSON.parse(await readFile(hostPath, 'utf8'))
    await writeFile(hostPath, JSON.stringify({
      ...host, version: '0.1.5-rc.1', dependencies: { yaml: '^2.9.0' },
    }))
    await cp(parserPackage, join(input.host, 'node_modules', 'yaml'), { recursive: true })
    const result = run(input, "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n")
    expect(result.status, result.stderr).toBe(0)
  })

  test('uses the legacy Host declared filesystem skill parser without ambient YAML', async () => {
    const input = await fixture()
    const hostPath = join(input.host, 'package.json')
    const host = JSON.parse(await readFile(hostPath, 'utf8'))
    await writeFile(hostPath, JSON.stringify({
      ...host, version: '0.1.5-rc.3',
      dependencies: { '@deepseek-ai/dsh-skill-filesystem': '^0.1.5-rc.3', 'js-yaml': '^4.2.0' },
    }))
    const skill = join(input.host, 'node_modules', '@deepseek-ai', 'dsh-skill-filesystem')
    await mkdir(join(skill, 'node_modules'), { recursive: true })
    await writeFile(join(skill, 'package.json'), JSON.stringify({
      name: '@deepseek-ai/dsh-skill-filesystem', version: '0.1.5-rc.3',
      dependencies: { yaml: '^2.4.2' },
    }))
    await cp(parserPackage, join(skill, 'node_modules', 'yaml'), { recursive: true })
    const source = "- id: first-party\n  name: '@dsh-ray/assistant-web-owner'\n  config:\n    statePath: !!js dshHomePath('state/policy.sqlite')\n"
    const accepted = run(input, source)
    expect(accepted.status, accepted.stderr).toBe(0)

    await writeFile(join(skill, 'package.json'), JSON.stringify({
      name: '@deepseek-ai/dsh-skill-filesystem', version: '0.1.5-rc.3', dependencies: {},
    }))
    const rejected = run(input, source)
    expect(rejected.status).toBe(1)
    expect(rejected.stderr).toContain('canonical DSH executable')
  })

  test('accepts <rayHome>/state/* DB paths while locking credentials-keychain to $DSH_HOME and rejecting escapes', async () => {
    const input = await fixture()
    const rayHome = join(input.root, 'external-ray')
    await mkdir(join(rayHome, 'state', 'personal-memory'), { recursive: true })
    await mkdir(join(rayHome, 'state', 'credentials-keychain'), { recursive: true })

    const acceptedYaml = [
      '- id: dsh-ray-assistant-policy',
      "  name: '@dsh-ray/assistant-policy'",
      '  config:',
      `    rayHome: ${rayHome}`,
      `    databasePath: ${join(rayHome, 'state', 'assistant-policy', 'policy.sqlite')}`,
      '- id: dsh-ray-personal-memory',
      "  name: '@dsh-ray/personal-memory'",
      '  config:',
      `    databasePath: ${join(rayHome, 'state', 'personal-memory', 'memory.sqlite')}`,
      '- id: dsh-ray-credentials-keychain',
      "  name: '@dsh-ray/credentials-keychain'",
      '  config:',
      `    databasePath: ${join(input.home, 'credentials-keychain', 'keys.sqlite')}`,
      '',
    ].join('\n')
    const accepted = run(input, acceptedYaml, { RAY_HOME: rayHome })
    expect(accepted.status, accepted.stderr).toBe(0)

    const credInRayYaml = [
      '- id: dsh-ray-credentials-keychain',
      "  name: '@dsh-ray/credentials-keychain'",
      '  config:',
      `    databasePath: ${join(rayHome, 'state', 'credentials-keychain', 'keys.sqlite')}`,
      '',
    ].join('\n')
    const credRejected = run(input, credInRayYaml, { RAY_HOME: rayHome })
    expect(credRejected.status).toBe(1)
    expect(credRejected.stderr).toContain('resolves outside canonical DSH_HOME')

    const escapeYaml = [
      '- id: dsh-ray-personal-memory',
      "  name: '@dsh-ray/personal-memory'",
      '  config:',
      `    databasePath: ${join(input.root, 'outside', 'memory.sqlite')}`,
      '',
    ].join('\n')
    const escapeRejected = run(input, escapeYaml, { RAY_HOME: rayHome })
    expect(escapeRejected.status).toBe(1)
    expect(escapeRejected.stderr).toContain('resolves outside canonical')

    const renamedCredRowYaml = [
      '- id: custom-cred-row',
      "  name: '@dsh-ray/credentials-keychain'",
      '  config:',
      `    databasePath: ${join(rayHome, 'state', 'credentials-keychain', 'keys.sqlite')}`,
      '',
    ].join('\n')
    const renamedCredRejected = run(input, renamedCredRowYaml, { RAY_HOME: rayHome })
    expect(renamedCredRejected.status).toBe(1)
    expect(renamedCredRejected.stderr).toContain('resolves outside canonical DSH_HOME')

    const outsideRay = join(input.root, 'outside-ray')
    await mkdir(join(outsideRay, 'state'), { recursive: true })
    const untrustedPolicyYaml = [
      '- id: dsh-ray-assistant-policy',
      "  name: '@dsh-ray/assistant-policy'",
      '  config:',
      `    rayHome: ${outsideRay}`,
      `    databasePath: ${join(outsideRay, 'state', 'a.sqlite')}`,
      '',
    ].join('\n')
    const untrustedPolicyRejected = run(input, untrustedPolicyYaml, { HOME: input.root })
    expect(untrustedPolicyRejected.status).toBe(1)
    expect(untrustedPolicyRejected.stderr).toContain('resolves outside allowed RAY_HOME')

    const untrustedPolicyOmittedDbYaml = [
      '- id: dsh-ray-assistant-policy',
      "  name: '@dsh-ray/assistant-policy'",
      '  config:',
      `    rayHome: ${outsideRay}`,
      '',
    ].join('\n')
    const untrustedPolicyOmittedDbRejected = run(input, untrustedPolicyOmittedDbYaml, { HOME: input.root })
    expect(untrustedPolicyOmittedDbRejected.status).toBe(1)
    expect(untrustedPolicyOmittedDbRejected.stderr).toContain('resolves outside allowed RAY_HOME')

    const untrustedPaYaml = [
      '- id: dsh-ray-personal-assistant',
      "  name: '@dsh-ray/personal-assistant'",
      '  config:',
      '    assistantPolicy:',
      `      rayHome: ${outsideRay}`,
      '',
    ].join('\n')
    const untrustedPaRejected = run(input, untrustedPaYaml, { HOME: input.root })
    expect(untrustedPaRejected.status).toBe(1)
    expect(untrustedPaRejected.stderr).toContain('resolves outside allowed RAY_HOME')

    const symRay = join(input.root, 'sym-ray')
    await symlink(rayHome, symRay)
    const symlinkRayYaml = [
      '- id: dsh-ray-assistant-policy',
      "  name: '@dsh-ray/assistant-policy'",
      '  config:',
      `    rayHome: ${symRay}`,
      '',
    ].join('\n')
    const symlinkRayRejected = run(input, symlinkRayYaml, { HOME: input.root, RAY_HOME: rayHome })
    expect(symlinkRayRejected.status).toBe(1)
    expect(symlinkRayRejected.stderr).toContain('symbolic link')
  })
})
