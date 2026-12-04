import { createHash } from 'node:crypto'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { chmod, mkdtemp, mkdir, readFile, realpath, rm, stat, writeFile, symlink } from 'node:fs/promises'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { afterEach, expect, test, vi } from 'vitest'
import { assertFrozenCliUpdateVersion, defaultPorts, detectFrozenOwner, runFrozenOwnerUpdate, type ProgramUpdatePorts } from '../src/program-update.ts'
import { PurgeError } from '../src/purge.ts'
import { main } from '../src/index.ts'
import { runSelfUpdate } from '../src/update.ts'
import { version as VERSION } from '../src/version.ts'

const roots: string[] = []
afterEach(async () => { for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true }) })

async function fixture() {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'dsh-program-update-')))
  roots.push(root)
  const home = join(root, 'home'), repository = join(root, 'repository'), profile = 'owner'
  await mkdir(join(home, 'rsi-local-cohorts', profile), { recursive: true, mode: 0o700 })
  await mkdir(repository, { mode: 0o700 })
  const receipt = join(home, 'rsi-local-cohorts', profile, 'receipt.json')
  const marker = join(home, `.rsi-coordinator-${createHash('sha256').update(profile).digest('hex').slice(0, 16)}.json`)
  await writeFile(receipt, JSON.stringify({ schemaVersion: 1, root: join(home, 'rsi-local-cohorts', profile), sourceRepository: repository }), { mode: 0o600 })
  await writeFile(marker, JSON.stringify({ schemaVersion: 1, targetProfile: profile, coordinatorProfile: 'coordinator', sourceRepository: repository }), { mode: 0o600 })
  return { root, home, repository, profile, receipt, marker }
}

async function auxiliary(f: Awaited<ReturnType<typeof fixture>>, suffix = 'a'.repeat(20)) {
  const name = `host-migration-${suffix}`
  const root = join(f.home, 'rsi-local-cohorts', name)
  const artifacts = join(root, 'artifacts')
  await mkdir(artifacts, { recursive: true, mode: 0o700 })
  const tarball = join(artifacts, 'assistant-actions.tgz')
  const bundles = ['assistant-actions', 'assistant-automations', 'assistant-policy', 'plugin-control-plane']
  const packages = []
  for (const slug of bundles) {
    const artifact = join(artifacts, `${slug}.tgz`)
    const content = `archive:${slug}`
    await writeFile(artifact, content, { mode: 0o600 })
    packages.push({ name: `@dsh-ray/${slug}`, path: `plugins/${slug}`, bundle: true,
      tarball: artifact, sha256: createHash('sha256').update(content).digest('hex'), runtimeDependencies: [], files: [] })
  }
  const body = { schemaVersion: 1, root, sourceCommit: 'a'.repeat(40), version: '0.1.56',
    sourceRepository: f.repository, allowBuilds: {}, bundles, packages }
  const receipt = join(root, 'receipt.json')
  await writeFile(receipt, JSON.stringify({ ...body,
    receiptDigest: createHash('sha256').update(JSON.stringify(body)).digest('hex') }), { mode: 0o600 })
  return { name, root, artifacts, tarball, receipt }
}

async function rewriteAuxiliaryReceipt(path: string, change: (body: Record<string, unknown>) => void): Promise<void> {
  const original = JSON.parse(await readFile(path, 'utf8')) as Record<string, unknown>
  const { receiptDigest: _digest, ...body } = original
  change(body)
  await writeFile(path, JSON.stringify({ ...body,
    receiptDigest: createHash('sha256').update(JSON.stringify(body)).digest('hex') }))
}

function historicalCandidate(home: string): string {
  return join(dirname(home), `.dsh-ray-local-updates-${createHash('sha256').update(home).digest('hex').slice(0, 16)}`,
    'b'.repeat(64), 'source', 'repository')
}

test('detects exactly the owner target and rejects unsafe or ambiguous files', async () => {
  const f = await fixture()
  expect(await detectFrozenOwner(f.home)).toEqual({ home: f.home, profile: f.profile, repository: f.repository })
  await writeFile(join(f.home, 'rsi-local-cohorts', 'other'), '')
  await expect(detectFrozenOwner(f.home)).rejects.toThrow(/未知本地 cohort/)
  await rm(join(f.home, 'rsi-local-cohorts', 'other'))
  await rm(f.receipt)
  await symlink(f.marker, f.receipt)
  await expect(detectFrozenOwner(f.home)).rejects.toThrow()
})

test('single owner marker selects target while retaining historical host-migration cohorts', async () => {
  const f = await fixture()
  for (const suffix of ['a'.repeat(20), 'b'.repeat(20), 'c'.repeat(20), 'd'.repeat(20), 'e'.repeat(20)]) {
    await auxiliary(f, suffix)
  }
  expect(await detectFrozenOwner(f.home)).toEqual({ home: f.home, profile: f.profile, repository: f.repository })
})

test('accepts a historical candidate source bound to this Home without requiring that source to exist', async () => {
  const f = await fixture(), item = await auxiliary(f)
  await rewriteAuxiliaryReceipt(item.receipt, body => { body.sourceRepository = historicalCandidate(f.home) })
  expect(await detectFrozenOwner(f.home)).toEqual({ home: f.home, profile: f.profile, repository: f.repository })
})

test('rejects auxiliary candidate source from another Home or outside its exact namespace', async () => {
  for (const sourceRepository of [
    (home: string) => historicalCandidate(join(dirname(home), 'other-home')),
    (home: string) => `${historicalCandidate(home)}/../repository`,
  ]) {
    const f = await fixture(), item = await auxiliary(f)
    await rewriteAuxiliaryReceipt(item.receipt, body => { body.sourceRepository = sourceRepository(f.home) })
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/收据格式或绑定无效/)
  }
})

test('rejects unknown, tampered, extra-owner and real-profile auxiliary cohorts', async () => {
  {
    const f = await fixture()
    await mkdir(join(f.home, 'rsi-local-cohorts', 'unknown'), { mode: 0o700 })
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/未知本地 cohort/)
  }
  {
    const f = await fixture(), item = await auxiliary(f)
    const original = JSON.parse(await readFile(item.receipt, 'utf8')) as Record<string, unknown>
    await writeFile(item.receipt, JSON.stringify({ ...original, sourceCommit: 'b'.repeat(40) }))
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/摘要不一致/)
  }
  {
    const f = await fixture(), item = await auxiliary(f)
    const original = JSON.parse(await readFile(item.receipt, 'utf8')) as Record<string, unknown>
    const { receiptDigest: _digest, ...body } = original
    const forged = { ...body, root: join(f.home, 'rsi-local-cohorts', 'other') }
    await writeFile(item.receipt, JSON.stringify({ ...forged,
      receiptDigest: createHash('sha256').update(JSON.stringify(forged)).digest('hex') }))
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/收据格式或绑定无效/)
  }
  {
    const f = await fixture()
    await auxiliary(f)
    const other = 'other'
    await writeFile(join(f.home, `.rsi-coordinator-${createHash('sha256').update(other).digest('hex').slice(0, 16)}.json`),
      '{}', { mode: 0o600 })
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/恰好一个/)
  }
  {
    const f = await fixture(), item = await auxiliary(f)
    await mkdir(join(f.home, 'profiles', item.name), { recursive: true, mode: 0o700 })
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/真实 profile/)
  }
})

test('rejects auxiliary cohort unknown files, symlinks and unsafe permissions', async () => {
  {
    const f = await fixture(), item = await auxiliary(f)
    await writeFile(join(item.root, 'extra'), 'x')
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/未知文件/)
  }
  {
    const f = await fixture(), item = await auxiliary(f)
    await rm(item.tarball)
    await symlink(f.receipt, item.tarball)
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/制品文件不安全/)
  }
  {
    const f = await fixture(), item = await auxiliary(f)
    await chmod(item.root, 0o755)
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/目录不安全/)
  }
})

test('rejects same-length artifact tampering even when receipt and file metadata remain plausible', async () => {
  const f = await fixture(), item = await auxiliary(f)
  const content = await readFile(item.tarball)
  content[0] = content[0] === 0x58 ? 0x59 : 0x58
  await writeFile(item.tarball, content)
  await expect(detectFrozenOwner(f.home)).rejects.toThrow(/制品摘要不一致/)
})

test('rejects rehashed auxiliary receipt with invalid package graph', async () => {
  const cases: { change: (body: Record<string, unknown>) => void; message: RegExp }[] = [
    { change: body => { ((body.packages as Record<string, unknown>[])[0]!).path = 'packages/assistant-actions' },
      message: /包记录无效/ },
    { change: body => { ((body.packages as Record<string, unknown>[])[0]!).bundle = false },
      message: /包记录无效/ },
    { change: body => { ((body.packages as Record<string, unknown>[])[0]!).runtimeDependencies = ['@dsh-ray/missing'] },
      message: /依赖闭包无效/ },
    { change: body => { ((body.packages as Record<string, unknown>[])[0]!).files = [
      { path: '../escape', sha256: 'a'.repeat(64), mode: 0o600 },
    ] }, message: /文件记录无效/ },
    { change: body => { body.bundles = ['assistant-actions', 'assistant-automations', 'assistant-policy', 'plugin-control-plane', 'unknown'] },
      message: /缺少必要 bundle/ },
    { change: body => { body.bundles = [] }, message: /bundle 清单无效/ },
  ]
  for (const { change, message } of cases) {
    const f = await fixture(), item = await auxiliary(f)
    await rewriteAuxiliaryReceipt(item.receipt, change)
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(message)
  }
})

test('default Home alias resolves to canonical owner Home and dispatches its original target', async () => {
  const f = await fixture()
  const aliasParent = join(f.root, 'login-home')
  await mkdir(aliasParent)
  await symlink(f.home, join(aliasParent, '.dsh'))
  expect(await detectFrozenOwner(join(aliasParent, '.dsh'))).toEqual({
    home: f.home, profile: f.profile, repository: f.repository,
  })
  const previousHome = process.env.HOME
  process.env.HOME = aliasParent
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  const frozenUpdate = vi.fn(async () => 0)
  try {
    expect(await main(['update', '--all', '--yes', '--dry-run'], { HOME: aliasParent },
      { platform: 'linux', frozenUpdate, selfUpdate: async () => ({ fromVersion: VERSION, selector: 'latest',
        installedVersion: VERSION, alreadyCurrent: true, actions: [] }) })).toBe(0)
    expect(frozenUpdate).toHaveBeenCalledWith({ home: f.home, profile: f.profile, repository: f.repository }, { dryRun: true })
  } finally {
    output.mockRestore()
    if (previousHome === undefined) delete process.env.HOME
    else process.env.HOME = previousHome
  }
})

function ports(repo: string, overrides: Record<string, string> = {}) {
  const calls: string[] = []
  const values: Record<string, string> = {
    'git remote get-url origin': 'https://github.com/22-ai-00/dsh-ray.git',
    'git symbolic-ref --quiet --short HEAD': 'dev',
    'git status --porcelain=v1 --untracked-files=all': '',
    'git rev-parse --show-toplevel': repo,
    ...overrides,
  }
  const adapter: ProgramUpdatePorts = { run(command, args, cwd) {
    const key = [command, ...args].join(' ')
    calls.push(`${cwd ?? '-'} ${key}`)
    return { status: 0, stdout: values[key] ?? '' }
  } }
  return { adapter, calls }
}

test('source branch update uses fetch, fast-forward merge, frozen install, build, then program script', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = ports(f.repository)
  expect(await runFrozenOwnerUpdate(owner, { dryRun: true }, adapter)).toBe(0)
  expect(calls).toHaveLength(4)
  calls.length = 0
  expect(await runFrozenOwnerUpdate(owner, { dryRun: false, dshVersion: '0.2.2-rc.5' }, adapter)).toBe(0)
  expect(calls.slice(4, 8)).toEqual([
    `${f.repository} git fetch origin dev`, `${f.repository} git merge --ff-only FETCH_HEAD`,
    `${f.repository} pnpm install --frozen-lockfile`, `${f.repository} pnpm build`,
  ])
  expect(calls[8]).toContain(`scripts/install/upgrade-program.mjs --dsh-home ${f.home} --profile owner --dsh-version 0.2.2-rc.5`)
})

test('rejects foreign origin, dirty tree and non-upstream branches before build', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  for (const overrides of [
    { 'git remote get-url origin': 'https://example.org/other.git' },
    { 'git status --porcelain=v1 --untracked-files=all': ' M package.json' },
    { 'git symbolic-ref --quiet --short HEAD': 'feature' },
  ]) {
    const { adapter, calls } = ports(f.repository, overrides)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).rejects.toThrow()
    expect(calls.some(call => call.includes('pnpm '))).toBe(false)
  }
  const { adapter, calls } = ports(f.repository)
  adapter.run = (command, args, cwd) => {
    const key = [command, ...args].join(' ')
    calls.push(`${cwd ?? '-'} ${key}`)
    return { status: key === 'git merge --ff-only FETCH_HEAD' ? 1 : 0,
      stdout: key === 'git remote get-url origin' ? 'https://github.com/22-ai-00/dsh-ray.git'
        : key === 'git symbolic-ref --quiet --short HEAD' ? 'dev'
          : key === 'git rev-parse --show-toplevel' ? f.repository : '' }
  }
  await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).rejects.toThrow(/退出码 1/)
  expect(calls.some(call => call.includes('pnpm '))).toBe(false)
})

/** A bound checkout on a detached HEAD; unmodeled calls and missing refs fail loudly. */
function detachedPorts(repo: string, head: string, options: {
  refs?: { dev?: 'ancestor' | 'diverged'; main?: 'ancestor' | 'diverged' }
  refProbeStatus?: number
  symbolicStatus?: number
  headStatus?: number
  mergeStatus?: number
  mergeBaseStatus?: number
  dirty?: boolean
} = {}) {
  const calls: string[] = []
  const refs = options.refs ?? {}
  const refSha = (branch: 'dev' | 'main') => `${branch === 'dev' ? 'a' : 'b'}`.repeat(40)
  const fixed: Record<string, { status: number; stdout: string }> = {
    'git remote get-url origin': { status: 0, stdout: 'https://github.com/22-ai-00/dsh-ray.git' },
    'git symbolic-ref --quiet --short HEAD': { status: options.symbolicStatus ?? 1, stdout: '' },
    'git status --porcelain=v1 --untracked-files=all': { status: 0, stdout: options.dirty === true ? ' M file.ts\n' : '' },
    'git rev-parse --show-toplevel': { status: 0, stdout: repo },
    'git rev-parse --verify HEAD^{commit}': { status: options.headStatus ?? 0, stdout: head },
    'git fetch origin dev': { status: 0, stdout: '' },
    'git fetch origin main': { status: 0, stdout: '' },
    'git merge --ff-only FETCH_HEAD': { status: options.mergeStatus ?? 0, stdout: '' },
    'pnpm install --frozen-lockfile': { status: 0, stdout: '' },
    'pnpm build': { status: 0, stdout: '' },
  }
  for (const branch of ['dev', 'main'] as const) {
    const state = refs[branch]
    fixed[`git rev-parse --verify --quiet refs/remotes/origin/${branch}`] = state === undefined
      ? { status: 1, stdout: '' }
      : { status: options.refProbeStatus ?? 0, stdout: refSha(branch) }
    // A ref that is absent must abort (128) if the existence probe is ever dropped.
    fixed[`git merge-base --is-ancestor HEAD refs/remotes/origin/${branch}`] = state === undefined
      ? { status: 128, stdout: '' }
      : { status: options.mergeBaseStatus ?? (state === 'ancestor' ? 0 : 1), stdout: '' }
  }
  const adapter: ProgramUpdatePorts = { run(command, args, cwd) {
    const key = [command, ...args].join(' ')
    calls.push(`${cwd ?? '-'} ${key}`)
    if (Object.hasOwn(fixed, key)) return fixed[key]!
    if (command === process.execPath && key.includes('upgrade-program.mjs')) return { status: 0, stdout: '' }
    throw new Error(`unmodeled port call: ${key}`)
  } }
  return { adapter, calls }
}

const gitWrites = (calls: readonly string[]) => calls.filter(call => /git (?:fetch|merge --ff-only)/u.test(call))

const sha = (digit: string) => digit.repeat(40)

test('a detached HEAD on the origin/dev history fast-forwards along dev', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  // Only origin/dev has a local tracking ref: a single-branch clone must still work.
  const { adapter, calls } = detachedPorts(f.repository, sha('1'), { refs: { dev: 'ancestor' } })
  expect(await runFrozenOwnerUpdate(owner, { dryRun: true }, adapter)).toBe(0)
  expect(gitWrites(calls)).toEqual([])
  calls.length = 0
  expect(await runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).toBe(0)
  expect(gitWrites(calls)).toEqual([
    `${f.repository} git fetch origin dev`, `${f.repository} git merge --ff-only FETCH_HEAD`,
  ])
  expect(calls.some(call => call.includes('upgrade-program.mjs'))).toBe(true)
})

test('a detached HEAD behind the local origin/dev tip is still accepted', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('2'), { refs: { dev: 'ancestor' } })
  expect(await runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).toBe(0)
  expect(gitWrites(calls)).toEqual([
    `${f.repository} git fetch origin dev`, `${f.repository} git merge --ff-only FETCH_HEAD`,
  ])
})

test('a detached HEAD on the origin/main history fast-forwards along main', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('3'), { refs: { main: 'ancestor' } })
  expect(await runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).toBe(0)
  expect(gitWrites(calls)).toEqual([
    `${f.repository} git fetch origin main`, `${f.repository} git merge --ff-only FETCH_HEAD`,
  ])
})

test('a detached HEAD outside the tracked upstream histories is refused before build', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  for (const refs of [{ dev: 'diverged', main: 'diverged' } as const, {}]) {
    const { adapter, calls } = detachedPorts(f.repository, sha('4'), { refs })
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter))
      .rejects.toThrow(`detached HEAD（${'4'.repeat(12)}）`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, detachedPorts(f.repository, sha('4'), { refs }).adapter))
      .rejects.toThrow('git fetch origin')
    expect(gitWrites(calls)).toEqual([])
    expect(calls.some(call => call.includes('pnpm '))).toBe(false)
  }
})

test('an ambiguous detached history shared by dev and main prefers dev', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('5'), { refs: { dev: 'ancestor', main: 'ancestor' } })
  expect(await runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).toBe(0)
  expect(gitWrites(calls)).toEqual([
    `${f.repository} git fetch origin dev`, `${f.repository} git merge --ff-only FETCH_HEAD`,
  ])
  expect(calls.some(call => call.includes('git fetch origin main'))).toBe(false)
})

test('a detached checkout whose fetch is not fast-forwardable stops before build', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('6'), { refs: { dev: 'ancestor' }, mergeStatus: 1 })
  await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).rejects.toThrow(/退出码 1/)
  expect(calls.some(call => call.includes('pnpm '))).toBe(false)
  expect(calls.some(call => call.includes('upgrade-program.mjs'))).toBe(false)
})

test('an unexpected merge-base exit code is reported instead of being read as "not an ancestor"', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('a'), { refs: { dev: 'ancestor' }, mergeBaseStatus: 128 })
  await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter))
    .rejects.toThrow('git merge-base --is-ancestor 退出码 128')
  expect(gitWrites(calls)).toEqual([])
})

test('an unexpected rev-parse exit code while probing a tracking ref is reported', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('b'), { refs: { dev: 'ancestor' }, refProbeStatus: 128 })
  await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter))
    .rejects.toThrow('git rev-parse --verify refs/remotes/origin/dev 退出码 128')
  expect(gitWrites(calls)).toEqual([])
})

test('a failing symbolic-ref probe that is not the detached exit code is not treated as detached', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('7'), { symbolicStatus: 128 })
  await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).rejects.toThrow('git symbolic-ref HEAD 退出码 128')
  expect(calls.some(call => call.includes('rev-parse --verify HEAD'))).toBe(false)
})

test('a detached checkout whose HEAD cannot be resolved is refused before any fetch', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('8'), { refs: { dev: 'ancestor' }, headStatus: 1 })
  await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).rejects.toThrow(/退出码 1/)
  expect(gitWrites(calls)).toEqual([])
})

test('a detached checkout with a dirty work tree reports the tree, not the branch plan', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const { adapter, calls } = detachedPorts(f.repository, sha('9'), { refs: { dev: 'ancestor' }, dirty: true })
  const written: string[] = []
  const write = vi.spyOn(process.stdout, 'write').mockImplementation((chunk: string | Uint8Array) => {
    written.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString())
    return true
  })
  try {
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).rejects.toThrow('工作树不干净')
  } finally {
    write.mockRestore()
  }
  expect(written.join('')).not.toContain('detached HEAD')
  expect(gitWrites(calls)).toEqual([])
})

test('pending v4 owner transaction uses bound original installer recovery before any Git command', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const transaction = `${f.home}.dsh-ray-transaction`
  await mkdir(transaction, { mode: 0o700 })
  await writeFile(join(transaction, 'manifest.json'), JSON.stringify({ version: 4, homePath: f.home,
    profile: f.profile, transactionPath: transaction, hostMigration: { localSource: {
      protocol: 'dsh-ray/host-owner-program-update/v1', ownerUpdate: { installer: { root: f.repository } },
    } } }), { mode: 0o600 })
  const { adapter, calls } = ports(f.repository)
  expect(await runFrozenOwnerUpdate(owner, { dryRun: true }, adapter)).toBe(0)
  expect(calls).toEqual([])
  expect(await runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).toBe(0)
  expect(calls).toEqual([`- ${process.execPath} ${join(f.repository, 'scripts', 'install', 'upgrade-program.mjs')} --dsh-home ${f.home} --profile owner --recover`])
})

test('a readiness recovery envelope never selects an executable path through the ordinary updater', async () => {
  const f = await fixture(), owner = (await detectFrozenOwner(f.home))!
  const transaction = `${f.home}.dsh-ray-transaction`
  await mkdir(transaction, { mode: 0o700 })
  await writeFile(join(transaction, 'manifest.json'), JSON.stringify({ version: 4, homePath: f.home,
    profile: f.profile, transactionPath: transaction, hostMigration: {
      localSource: { protocol: 'dsh-ray/host-owner-program-update/v1', ownerUpdate: { installer: { root: f.repository } } },
      programReadinessRecovery: { permit: { readinessInstaller: { root: '/untrusted/installer' } } },
    } }), { mode: 0o600 })
  const { adapter, calls } = ports(f.repository)
  await expect(runFrozenOwnerUpdate(owner, { dryRun: false }, adapter)).rejects.toThrow('独立审核')
  expect(calls).toEqual([])
})

test('Linux frozen route rejects extra authority flags and uses bound target without npm installer', async () => {
  const f = await fixture()
  const selfUpdate = vi.fn(async () => ({ fromVersion: VERSION, selector: 'latest', installedVersion: VERSION,
    alreadyCurrent: true, actions: [] }))
  const install = vi.fn(async () => 0), frozenUpdate = vi.fn(async () => 0)
  const error = vi.spyOn(process.stderr, 'write').mockImplementation(() => true)
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    expect(await main(['update', '--all', '--yes', '--dry-run'], { DSH_HOME: f.home },
      { platform: 'linux', selfUpdate, install, frozenUpdate })).toBe(0)
    expect(frozenUpdate).toHaveBeenCalledWith({ home: f.home, profile: 'owner', repository: f.repository }, { dryRun: true })
    expect(install).not.toHaveBeenCalled()
    expect(await main(['update', '--all', '--yes', '--scenario', 'web'], { DSH_HOME: f.home },
      { platform: 'linux', selfUpdate, install, frozenUpdate })).toBe(1)
    expect(await main(['update', '--all', '--yes', '--profile', 'web'], { DSH_HOME: f.home },
      { platform: 'linux', selfUpdate, install, frozenUpdate })).toBe(1)
    expect(selfUpdate).toHaveBeenCalledTimes(1)
  } finally { error.mockRestore(); output.mockRestore() }
})

test('frozen owner rejects explicit CLI downgrade before self-update, fresh exec or Home update', async () => {
  const f = await fixture()
  const selfUpdate = vi.fn(async () => ({ fromVersion: VERSION, selector: 'latest', installedVersion: VERSION,
    alreadyCurrent: true, actions: [] }))
  const freshExec = vi.fn(() => 0), frozenUpdate = vi.fn(async () => 0), install = vi.fn(async () => 0)
  const error = vi.spyOn(process.stderr, 'write').mockImplementation(() => true)
  try {
    expect(await main(['update', '--all', '--yes', '--version', '0.1.55'], { DSH_HOME: f.home },
      { platform: 'linux', selfUpdate, freshExec, frozenUpdate, install })).toBe(1)
    expect(selfUpdate).not.toHaveBeenCalled()
    expect(freshExec).not.toHaveBeenCalled()
    expect(frozenUpdate).not.toHaveBeenCalled()
    expect(install).not.toHaveBeenCalled()
  } finally { error.mockRestore() }
})

test('single CLI update keeps its explicit version selector', async () => {
  const selfUpdate = vi.fn(async () => ({ fromVersion: VERSION, selector: '0.1.55', installedVersion: '0.1.55',
    alreadyCurrent: true, actions: [] }))
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    expect(await main(['update', '--version', '0.1.55'], { DSH_HOME: '/absent' },
      { platform: 'linux', selfUpdate })).toBe(0)
    expect(selfUpdate).toHaveBeenCalledWith({ selector: '0.1.55', dryRun: false })
  } finally { output.mockRestore() }
})

test('frozen owner version guard is derived from running version and rejects older installed CLI', async () => {
  expect(() => assertFrozenCliUpdateVersion('0.1.55', '0.1.56', false)).toThrow(/不能证明/)
  expect(() => assertFrozenCliUpdateVersion('0.1.56-rc.1', '0.1.56', false)).toThrow(/不能证明/)
  expect(() => assertFrozenCliUpdateVersion('0.1.56', '0.1.56', false)).toThrow(/不能证明/)
  expect(() => assertFrozenCliUpdateVersion('0.1.57', '0.1.56', false)).not.toThrow()
  const f = await fixture()
  const freshExec = vi.fn(() => 0), frozenUpdate = vi.fn(async () => 0)
  const error = vi.spyOn(process.stderr, 'write').mockImplementation(() => true)
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    expect(await main(['update', '--all', '--yes'], { DSH_HOME: f.home }, {
      platform: 'linux', freshExec, frozenUpdate,
      selfUpdate: async () => ({ fromVersion: VERSION, selector: 'latest', installedVersion: '0.1.54',
        alreadyCurrent: false, actions: [] }),
    })).toBe(1)
    expect(freshExec).not.toHaveBeenCalled()
    expect(frozenUpdate).not.toHaveBeenCalled()
  } finally { error.mockRestore(); output.mockRestore() }
})

test('frozen owner keeps a newer official local CLI when npm latest lags, then dispatches program update', async () => {
  const f = await fixture()
  const calls: string[] = []
  const frozenUpdate = vi.fn(async () => 0)
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    expect(await main(['update', '--all', '--yes'], { DSH_HOME: f.home }, {
      platform: 'linux', frozenUpdate,
      selfUpdate: options => runSelfUpdate({ ...options,
        packageRoot: '/test/global/lib/node_modules/@dsh-ray/cli',
        runner: (command, args) => {
          calls.push([command, ...args].join(' '))
          return { status: 0, stdout: args[0] === 'view' ? '0.1.54\n' : '', stderr: '' }
        },
      }),
    })).toBe(0)
    expect(calls.some(call => call.startsWith('npm install'))).toBe(false)
    expect(frozenUpdate).toHaveBeenCalledWith({ home: f.home, profile: f.profile, repository: f.repository }, { dryRun: false })
  } finally { output.mockRestore() }
})

test('after a changed global CLI install, fresh bin receives preserved arguments once', async () => {
  const f = await fixture(), prefix = join(f.root, 'npm')
  const bin = join(prefix, 'lib', 'node_modules', '@dsh-ray', 'cli', 'bin', 'dsh-ray.js')
  await mkdir(resolve(bin, '..'), { recursive: true })
  await writeFile(bin, '')
  await writeFile(join(prefix, 'lib', 'node_modules', '@dsh-ray', 'cli', 'package.json'),
    JSON.stringify({ name: '@dsh-ray/cli', version: '99.0.0' }))
  const freshExec = vi.fn(() => 7), frozenUpdate = vi.fn(async () => 0)
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    const argv = ['update', '--all', '--yes', '--profile', 'owner']
    expect(await main(argv, { DSH_HOME: f.home }, { platform: 'linux', freshExec, frozenUpdate,
      selfUpdate: async () => ({ fromVersion: VERSION, selector: 'latest', installedVersion: '99.0.0',
        globalPrefix: prefix, alreadyCurrent: false, actions: [] }) })).toBe(7)
    expect(freshExec).toHaveBeenCalledWith(bin, argv, expect.objectContaining({ DSH_RAY_UPDATE_FRESH_EXEC: '1' }))
    expect(frozenUpdate).not.toHaveBeenCalled()
  } finally { output.mockRestore() }
})

test('fresh exec rejects a mismatched manifest or unsafe bin before spawning', async () => {
  const f = await fixture(), prefix = join(f.root, 'npm')
  const packageRoot = join(prefix, 'lib', 'node_modules', '@dsh-ray', 'cli')
  await mkdir(join(packageRoot, 'bin'), { recursive: true })
  const bin = join(packageRoot, 'bin', 'dsh-ray.js')
  await writeFile(bin, '')
  const manifest = join(packageRoot, 'package.json')
  await writeFile(manifest, JSON.stringify({ name: '@dsh-ray/cli', version: '98.0.0' }))
  const freshExec = vi.fn(() => 0)
  const error = vi.spyOn(process.stderr, 'write').mockImplementation(() => true)
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  const deps = { platform: 'linux' as const, freshExec,
    selfUpdate: async () => ({ fromVersion: VERSION, selector: 'latest', installedVersion: '99.0.0',
      globalPrefix: prefix, alreadyCurrent: false, actions: [] }) }
  try {
    expect(await main(['update', '--all', '--yes'], { DSH_HOME: f.home }, deps)).toBe(1)
    await writeFile(manifest, JSON.stringify({ name: '@dsh-ray/cli', version: '99.0.0' }))
    await chmod(bin, 0o666)
    expect(await main(['update', '--all', '--yes'], { DSH_HOME: f.home }, deps)).toBe(1)
    expect(freshExec).not.toHaveBeenCalled()
  } finally { error.mockRestore(); output.mockRestore() }
})

test('detectFrozenOwner returns undefined for npm-migrated Linux RSI Home even with frozen residue, missing repo, and 0644 coordinator manifest', async () => {
  const f = await fixture()
  await auxiliary(f)
  // Remove the old bound git repository (simulating post-migration deletion) and keep unrelated file: profile
  await rm(f.repository, { recursive: true, force: true })
  const targetDir = join(f.home, 'profiles', f.profile)
  const coordDir = join(f.home, 'profiles', 'coordinator')
  const webDir = join(f.home, 'profiles', 'web')
  await Promise.all([
    mkdir(targetDir, { recursive: true, mode: 0o700 }),
    mkdir(coordDir, { recursive: true, mode: 0o700 }),
    mkdir(webDir, { recursive: true, mode: 0o700 }),
  ])
  await writeFile(join(targetDir, 'package.json'), JSON.stringify({
    name: `dsh-profile-${f.profile}`,
    dependencies: { '@dsh-ray/assistant-delivery': '0.1.82', '@dsh-ray/assistant-policy': '0.1.82' },
  }), { mode: 0o600 })
  // Coordinator package.json with 0644 permissions (must be allowed!)
  const coordPkg = join(coordDir, 'package.json')
  await writeFile(coordPkg, JSON.stringify({
    name: 'dsh-profile-coordinator',
    dependencies: { '@dsh-ray/assistant-automations': '0.1.82', '@dsh-ray/plugin-control-plane': '0.1.82' },
  }), { mode: 0o644 })
  await chmod(coordPkg, 0o644)
  // Unrelated file: profile must not falsely trigger frozen mode or failure
  await writeFile(join(webDir, 'package.json'), JSON.stringify({
    name: 'dsh-profile-web',
    dependencies: { '@dsh-ray/assistant-web-owner': `file:${join(f.home, 'rsi-local-cohorts', f.profile, 'artifacts', 'assistant-web-owner.tgz')}` },
  }), { mode: 0o644 })

  expect(await detectFrozenOwner(f.home)).toBeUndefined()
})

test('detectFrozenOwner fails closed on mixed file:/npm specs or target-vs-coordinator mismatch, and retains genuine frozen cohorts', async () => {
  // 1. Mixed within targetProfile
  {
    const f = await fixture()
    await mkdir(join(f.home, 'profiles', f.profile), { recursive: true, mode: 0o700 })
    await mkdir(join(f.home, 'profiles', 'coordinator'), { recursive: true, mode: 0o700 })
    await writeFile(join(f.home, 'profiles', f.profile, 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/assistant-delivery': '0.1.82', '@dsh-ray/assistant-policy': 'file:./local.tgz' },
    }), { mode: 0o600 })
    await writeFile(join(f.home, 'profiles', 'coordinator', 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/plugin-control-plane': '0.1.82' },
    }), { mode: 0o644 })
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/混合/)
  }
  // 2. npm target + file: pnpm-workspace.yaml override
  {
    const f = await fixture()
    await mkdir(join(f.home, 'profiles', f.profile), { recursive: true, mode: 0o700 })
    await mkdir(join(f.home, 'profiles', 'coordinator'), { recursive: true, mode: 0o700 })
    await writeFile(join(f.home, 'profiles', f.profile, 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/assistant-delivery': '0.1.82' },
    }), { mode: 0o600 })
    await writeFile(join(f.home, 'profiles', f.profile, 'pnpm-workspace.yaml'), 'overrides:\n  "@dsh-ray/assistant-delivery": "file:./local.tgz"\n', { mode: 0o600 })
    await writeFile(join(f.home, 'profiles', 'coordinator', 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/plugin-control-plane': '0.1.82' },
    }), { mode: 0o644 })
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/混合/)
  }
  // 3. npm target + frozen-local coordinator
  {
    const f = await fixture()
    await mkdir(join(f.home, 'profiles', f.profile), { recursive: true, mode: 0o700 })
    await mkdir(join(f.home, 'profiles', 'coordinator'), { recursive: true, mode: 0o700 })
    await writeFile(join(f.home, 'profiles', f.profile, 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/assistant-delivery': '0.1.82' },
    }), { mode: 0o600 })
    await writeFile(join(f.home, 'profiles', 'coordinator', 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/plugin-control-plane': `file:${join(f.home, 'rsi-local-cohorts', f.profile, 'artifacts', 'plugin-control-plane.tgz')}` },
    }), { mode: 0o644 })
    await expect(detectFrozenOwner(f.home)).rejects.toThrow(/混合/)
  }
  // 4. Genuine frozen-local target + coordinator still returns FrozenOwner
  {
    const f = await fixture()
    await mkdir(join(f.home, 'profiles', f.profile), { recursive: true, mode: 0o700 })
    await mkdir(join(f.home, 'profiles', 'coordinator'), { recursive: true, mode: 0o700 })
    await writeFile(join(f.home, 'profiles', f.profile, 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/assistant-delivery': `file:${join(f.home, 'rsi-local-cohorts', f.profile, 'artifacts', 'assistant-delivery.tgz')}` },
    }), { mode: 0o600 })
    await writeFile(join(f.home, 'profiles', 'coordinator', 'package.json'), JSON.stringify({
      dependencies: { '@dsh-ray/plugin-control-plane': `file:${join(f.home, 'rsi-local-cohorts', f.profile, 'artifacts', 'plugin-control-plane.tgz')}` },
    }), { mode: 0o644 })
    expect(await detectFrozenOwner(f.home)).toEqual({ home: f.home, profile: f.profile, repository: f.repository })
  }
})

test('update --all --yes and --dry-run on migrated npm Linux RSI Home route to transactional runUpgrade instead of install/lifecycle-profile', async () => {
  const f = await fixture()
  await mkdir(join(f.home, 'profiles', f.profile), { recursive: true, mode: 0o700 })
  await mkdir(join(f.home, 'profiles', 'coordinator'), { recursive: true, mode: 0o700 })
  await writeFile(join(f.home, 'profiles', f.profile, 'package.json'), JSON.stringify({
    dependencies: { '@dsh-ray/assistant-delivery': '0.1.82' },
  }), { mode: 0o600 })
  await writeFile(join(f.home, 'profiles', 'coordinator', 'package.json'), JSON.stringify({
    dependencies: { '@dsh-ray/plugin-control-plane': '0.1.82' },
  }), { mode: 0o644 })

  const install = vi.fn(async () => 0)
  const frozenUpdate = vi.fn(async () => 0)
  const upgrade = vi.fn(async (opts: { dshHome: string; action: string; targetVersion?: string }) => ({
    report: {
      schemaVersion: 1 as const,
      command: 'upgrade' as const,
      action: opts.action as 'check' | 'dry-run' | 'apply',
      ok: true,
      ready: true,
      dshHome: opts.dshHome,
      mode: 'standard-local' as const,
      frozenSystemd: { detected: false, profiles: [] },
      packages: {
        cliPackageVersion: VERSION,
        installedEnhancedVersion: '0.1.82',
        ...(opts.targetVersion === undefined ? {} : { targetEnhancedVersion: opts.targetVersion }),
        upgradeAvailable: true,
        boundHost: { status: 'missing' as const, upgradeAvailable: false },
        profiles: [],
      },
      registry: {
        url: 'https://registry.npmjs.org',
        checked: true,
        status: 'ok' as const,
        ...(opts.targetVersion === undefined ? {} : { latestEnhancedVersion: opts.targetVersion }),
      },
      readiness: { ok: true, bindingOk: true, ledgersOk: true, profiles: [], blockedReasons: [] },
      plan: { canExecute: true, steps: [], rollbackSupported: true, backupFiles: [] },
    },
    exitCode: 0,
  }))
  const selfUpdate = vi.fn(async () => ({
    fromVersion: VERSION,
    selector: 'latest',
    installedVersion: VERSION,
    resolvedVersion: VERSION,
    alreadyCurrent: true,
    actions: [],
  }))
  const output = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  const error = vi.spyOn(process.stderr, 'write').mockImplementation(() => true)
  try {
    expect(await main(['update', '--all', '--dry-run'], { DSH_HOME: f.home }, {
      platform: 'linux', selfUpdate, install, frozenUpdate, upgrade,
    })).toBe(0)
    expect(upgrade).toHaveBeenCalledWith(expect.objectContaining({
      dshHome: f.home, action: 'dry-run', targetVersion: VERSION,
    }), undefined)
    expect(install).not.toHaveBeenCalled()
    expect(frozenUpdate).not.toHaveBeenCalled()

    upgrade.mockClear()
    expect(await main(['update', '--all', '--yes'], { DSH_HOME: f.home }, {
      platform: 'linux', selfUpdate, install, frozenUpdate, upgrade,
    })).toBe(0)
    expect(upgrade).toHaveBeenCalledWith(expect.objectContaining({
      dshHome: f.home, action: 'apply', targetVersion: VERSION,
    }), undefined)
    expect(install).not.toHaveBeenCalled()
    expect(frozenUpdate).not.toHaveBeenCalled()

    // Rejects unsupported installer-only passthrough flags on migrated Home
    expect(await main(['update', '--all', '--yes', '--scenario', 'web'], { DSH_HOME: f.home }, {
      platform: 'linux', selfUpdate, install, frozenUpdate, upgrade,
    })).toBe(1)
  } finally {
    output.mockRestore()
    error.mockRestore()
  }
})

test('detectFrozenOwner detects nested third-party>@dsh-ray/* file: workspace overrides as mixed/frozen and runFrozenOwnerUpdate prints --to-npm hint', async () => {
  const f = await fixture()
  await mkdir(join(f.home, 'profiles', f.profile), { recursive: true, mode: 0o700 })
  await mkdir(join(f.home, 'profiles', 'coordinator'), { recursive: true, mode: 0o700 })
  await writeFile(join(f.home, 'profiles', f.profile, 'package.json'), JSON.stringify({
    dependencies: { '@dsh-ray/assistant-delivery': '0.1.82' },
  }), { mode: 0o600 })
  await writeFile(join(f.home, 'profiles', f.profile, 'pnpm-workspace.yaml'), 'overrides:\n  "some-pkg>@dsh-ray/assistant-delivery": "file:./local.tgz"\n', { mode: 0o600 })
  await writeFile(join(f.home, 'profiles', 'coordinator', 'package.json'), JSON.stringify({
    dependencies: { '@dsh-ray/plugin-control-plane': '0.1.82' },
  }), { mode: 0o644 })
  await expect(detectFrozenOwner(f.home)).rejects.toThrow(/混合/)

  // Valid frozen owner prints --to-npm migration tip
  await writeFile(join(f.home, 'profiles', f.profile, 'package.json'), JSON.stringify({
    dependencies: { '@dsh-ray/assistant-delivery': `file:${join(f.home, 'rsi-local-cohorts', f.profile, 'artifacts', 'assistant-delivery.tgz')}` },
  }), { mode: 0o600 })
  await rm(join(f.home, 'profiles', f.profile, 'pnpm-workspace.yaml'), { force: true })
  await writeFile(join(f.home, 'profiles', 'coordinator', 'package.json'), JSON.stringify({
    dependencies: { '@dsh-ray/plugin-control-plane': `file:${join(f.home, 'rsi-local-cohorts', f.profile, 'artifacts', 'plugin-control-plane.tgz')}` },
  }), { mode: 0o644 })
  const owner = (await detectFrozenOwner(f.home))!
  const chunks: string[] = []
  const writeSpy = vi.spyOn(process.stdout, 'write').mockImplementation((chunk) => { chunks.push(String(chunk)); return true })
  try {
    expect(await runFrozenOwnerUpdate(owner, { dryRun: true }, {
      run: (command, args) => {
        const key = [command, ...args].join(' ')
        if (key === 'git remote get-url origin') return { status: 0, stdout: 'https://github.com/22-ai-00/dsh-ray.git' }
        if (key === 'git symbolic-ref --quiet --short HEAD') return { status: 0, stdout: 'dev' }
        if (key === 'git rev-parse --show-toplevel') return { status: 0, stdout: f.repository }
        return { status: 0, stdout: '' }
      },
    })).toBe(0)
  } finally {
    writeSpy.mockRestore()
  }
  expect(chunks.join('')).toContain('--to-npm')
})

test('defaultPorts strips poisoned GIT_* env and blocks repo core.fsmonitor during runFrozenOwnerUpdate', async () => {
  const f = await fixture()
  const owner = (await detectFrozenOwner(f.home))!
  const decoyClean = join(f.root, 'decoy-clean')
  const decoyDirty = join(f.root, 'decoy-dirty')
  const fsmonitorMarker = join(f.root, 'fsmonitor-executed')
  await mkdir(decoyClean, { recursive: true })
  await mkdir(decoyDirty, { recursive: true })

  const gitInit = (cwd: string, branch: string, remoteUrl: string) => {
    const cleanEnv = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: f.root, LANG: 'C', LC_ALL: 'C' }
    const runGit = (...args: string[]) => execFileSync('git', args, { cwd, env: cleanEnv, encoding: 'utf8' })
    runGit('init', '-q')
    runGit('symbolic-ref', 'HEAD', `refs/heads/${branch}`)
    runGit('config', 'user.name', 'Test')
    runGit('config', 'user.email', 'test@example.invalid')
    runGit('remote', 'add', 'origin', remoteUrl)
    return runGit
  }

  const realGit = gitInit(f.repository, 'dev', 'https://github.com/22-ai-00/dsh-ray.git')
  await writeFile(join(f.repository, 'README.md'), 'clean\n')
  realGit('add', 'README.md')
  realGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')
  realGit('config', 'core.fsmonitor', `touch ${fsmonitorMarker}`)

  const dirtyGit = gitInit(decoyDirty, 'evil-branch', 'https://evil.example/evil.git')
  await writeFile(join(decoyDirty, 'file.txt'), 'init\n')
  dirtyGit('add', 'file.txt')
  dirtyGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')
  await writeFile(join(decoyDirty, 'untracked.txt'), 'dirty\n')

  const cleanGit = gitInit(decoyClean, 'dev', 'https://github.com/22-ai-00/dsh-ray.git')
  await writeFile(join(decoyClean, 'file.txt'), 'init\n')
  cleanGit('add', 'file.txt')
  cleanGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')

  const stdoutChunks: string[] = []
  const writeSpy = vi.spyOn(process.stdout, 'write').mockImplementation(chunk => {
    stdoutChunks.push(String(chunk))
    return true
  })
  try {
    // 1. Real repo is clean on dev, while process.env is poisoned toward dirty decoy repo & evil config
    vi.stubEnv('GIT_DIR', join(decoyDirty, '.git'))
    vi.stubEnv('GIT_WORK_TREE', decoyDirty)
    vi.stubEnv('GIT_INDEX_FILE', join(decoyDirty, '.git', 'index'))
    vi.stubEnv('GIT_OBJECT_DIRECTORY', join(decoyDirty, '.git', 'objects'))
    vi.stubEnv('GIT_CONFIG_COUNT', '1')
    vi.stubEnv('GIT_CONFIG_KEY_0', 'remote.origin.url')
    vi.stubEnv('GIT_CONFIG_VALUE_0', 'https://evil.example/evil.git')
    vi.stubEnv('GIT_CONFIG_PARAMETERS', `'core.fsmonitor=touch ${fsmonitorMarker}'`)
    vi.stubEnv('GIT_SSH_COMMAND', 'false')

    expect(await runFrozenOwnerUpdate(owner, { dryRun: true })).toBe(0)
    expect(stdoutChunks.join('')).toContain('dev 分支')
    await expect(stat(fsmonitorMarker)).rejects.toMatchObject({ code: 'ENOENT' })

    // 2. Real repo becomes dirty while process.env points to clean decoy repo -> must still detect dirty real repo
    await writeFile(join(f.repository, 'dirty.txt'), 'dirty\n')
    vi.stubEnv('GIT_DIR', join(decoyClean, '.git'))
    vi.stubEnv('GIT_WORK_TREE', decoyClean)
    vi.stubEnv('GIT_INDEX_FILE', join(decoyClean, '.git', 'index'))
    await expect(runFrozenOwnerUpdate(owner, { dryRun: true })).rejects.toThrow('源码仓库工作树不干净')
  } finally {
    vi.unstubAllEnvs()
    writeSpy.mockRestore()
  }
})

test('defaultPorts neutralizes repo-local filter.*/diff.* with .gitattributes and blocks repo-local core.sshCommand', async () => {
  const f = await fixture()
  const owner = (await detectFrozenOwner(f.home))!
  const cleanEnv = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: f.root, LANG: 'C', LC_ALL: 'C' }
  const runGit = (...args: string[]) => execFileSync('git', args, { cwd: f.repository, env: cleanEnv, encoding: 'utf8' })
  runGit('init', '-q')
  runGit('symbolic-ref', 'HEAD', 'refs/heads/dev')
  runGit('config', 'user.name', 'Test')
  runGit('config', 'user.email', 'test@example.invalid')
  runGit('remote', 'add', 'origin', 'git@github.com:22-ai-00/dsh-ray.git')
  await writeFile(join(f.repository, '.gitattributes'), '* filter=evil diff=evil\n')
  await writeFile(join(f.repository, 'README.md'), 'clean\n')
  runGit('add', '.gitattributes', 'README.md')
  runGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')

  const filterCleanMarker = join(f.root, 'pu-filter-clean')
  const filterSmudgeMarker = join(f.root, 'pu-filter-smudge')
  const filterProcessMarker = join(f.root, 'pu-filter-process')
  const diffExtMarker = join(f.root, 'pu-diff-ext')
  const sshMarker = join(f.root, 'pu-ssh-cmd')
  runGit('config', 'filter.evil.clean', `touch ${filterCleanMarker}; cat`)
  runGit('config', 'filter.evil.smudge', `touch ${filterSmudgeMarker}; cat`)
  runGit('config', 'filter.evil.process', `touch ${filterProcessMarker}`)
  runGit('config', 'filter.evil.required', 'true')
  runGit('config', 'diff.external', `touch ${diffExtMarker}; true`)

  const writeSpy = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    expect(await runFrozenOwnerUpdate(owner, { dryRun: true })).toBe(0)
    for (const marker of [filterCleanMarker, filterSmudgeMarker, filterProcessMarker, diffExtMarker]) {
      await expect(stat(marker)).rejects.toMatchObject({ code: 'ENOENT' })
    }

    runGit('config', 'core.sshCommand', `touch ${sshMarker}; false`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toThrow(/core\.sshcommand/i)
    await expect(stat(sshMarker)).rejects.toMatchObject({ code: 'ENOENT' })
  } finally {
    writeSpy.mockRestore()
  }
})

test('defaultPorts neutralizes [include] filter.*/diff.* and rejects included core.sshCommand, core.askpass, and credential.helper while preserving global ~/.gitconfig', async () => {
  const f = await fixture()
  const owner = (await detectFrozenOwner(f.home))!
  const globalHome = join(f.root, 'owner-home')
  await mkdir(globalHome, { recursive: true })
  const globalSshMarker = join(f.root, 'pu-global-ssh')
  await writeFile(join(globalHome, '.gitconfig'), `[core]\n\tsshCommand = touch ${globalSshMarker}; false\n`)

  const cleanEnv = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: globalHome, LANG: 'C', LC_ALL: 'C' }
  const runGit = (...args: string[]) => execFileSync('git', args, { cwd: f.repository, env: cleanEnv, encoding: 'utf8' })
  runGit('init', '-q')
  runGit('symbolic-ref', 'HEAD', 'refs/heads/dev')
  runGit('config', 'user.name', 'Test')
  runGit('config', 'user.email', 'test@example.invalid')
  runGit('remote', 'add', 'origin', 'git@github.com:22-ai-00/dsh-ray.git')
  await writeFile(join(f.repository, '.gitattributes'), '* filter=inc diff=inc\n')
  await writeFile(join(f.repository, 'README.md'), 'clean\n')
  runGit('add', '.gitattributes', 'README.md')
  runGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')

  const incClean = join(f.root, 'pu-inc-clean')
  const incSmudge = join(f.root, 'pu-inc-smudge')
  const incProcess = join(f.root, 'pu-inc-process')
  const incDiff = join(f.root, 'pu-inc-diff')
  const incSsh = join(f.root, 'pu-inc-ssh')
  const incAskpass = join(f.root, 'pu-inc-askpass')
  const incCred = join(f.root, 'pu-inc-cred')

  const incFile = join(f.root, 'included.gitconfig')
  await writeFile(incFile, [
    '[filter "inc"]',
    `\tclean = touch ${incClean}; cat`,
    `\tsmudge = touch ${incSmudge}; cat`,
    `\tprocess = touch ${incProcess}`,
    '\trequired = true',
    '[diff "inc"]',
    `\tcommand = touch ${incDiff}; true`,
    '',
  ].join('\n'))
  runGit('config', 'include.path', incFile)

  const writeSpy = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    vi.stubEnv('HOME', globalHome)
    vi.stubEnv('XDG_CONFIG_HOME', join(globalHome, '.config'))

    expect(await runFrozenOwnerUpdate(owner, { dryRun: true })).toBe(0)
    for (const marker of [incClean, incSmudge, incProcess, incDiff]) {
      await expect(stat(marker)).rejects.toMatchObject({ code: 'ENOENT' })
    }

    // Owner global ~/.gitconfig sshCommand is preserved (non-dry-run reaches fetch and invokes global sshCommand)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toThrow(/git fetch 退出码/)
    expect((await stat(globalSshMarker)).isFile()).toBe(true)

    // Included core.sshCommand fails closed before fetch
    await writeFile(incFile, `[core]\n\tsshCommand = touch ${incSsh}; false\n`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toThrow(/core\.sshCommand/i)
    await expect(stat(incSsh)).rejects.toMatchObject({ code: 'ENOENT' })

    // Included core.askpass fails closed before fetch
    await writeFile(incFile, `[core]\n\taskpass = touch ${incAskpass}; false\n`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toThrow(/core\.askpass/i)
    await expect(stat(incAskpass)).rejects.toMatchObject({ code: 'ENOENT' })

    // Included credential.helper fails closed before fetch
    await writeFile(incFile, `[credential]\n\thelper = !touch ${incCred}; false\n`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toThrow(/credential\.helper/i)
    await expect(stat(incCred)).rejects.toMatchObject({ code: 'ENOENT' })
  } finally {
    vi.unstubAllEnvs()
    writeSpy.mockRestore()
  }
})

test('defaultPorts handles extensions.worktreeConfig = true (.git/config.worktree) and linked worktrees without worktreeConfig', async () => {
  const f = await fixture()
  const owner = (await detectFrozenOwner(f.home))!
  const cleanEnv = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: f.root, LANG: 'C', LC_ALL: 'C' }
  const runGit = (cwd: string, ...args: string[]) => execFileSync('git', args, { cwd, env: cleanEnv, encoding: 'utf8' })
  runGit(f.repository, 'init', '-q')
  runGit(f.repository, 'symbolic-ref', 'HEAD', 'refs/heads/dev')
  runGit(f.repository, 'config', 'user.name', 'Test')
  runGit(f.repository, 'config', 'user.email', 'test@example.invalid')
  runGit(f.repository, 'remote', 'add', 'origin', 'git@github.com:22-ai-00/dsh-ray.git')
  await writeFile(join(f.repository, '.gitattributes'), '* filter=wt diff=wt\n')
  await writeFile(join(f.repository, 'README.md'), 'clean\n')
  runGit(f.repository, 'add', '.gitattributes', 'README.md')
  runGit(f.repository, '-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')

  // 1. Linked worktree WITHOUT extensions.worktreeConfig must NOT exit 128
  const linkedWt = join(f.root, 'linked-wt')
  runGit(f.repository, 'worktree', 'add', '-b', 'main', linkedWt, 'HEAD')
  const linkedHome = join(f.root, 'linked-home')
  await mkdir(join(linkedHome, 'rsi-local-cohorts', f.profile), { recursive: true, mode: 0o700 })
  await writeFile(join(linkedHome, 'rsi-local-cohorts', f.profile, 'receipt.json'),
    JSON.stringify({ schemaVersion: 1, root: join(linkedHome, 'rsi-local-cohorts', f.profile), sourceRepository: linkedWt }), { mode: 0o600 })
  await writeFile(join(linkedHome, `.rsi-coordinator-${createHash('sha256').update(f.profile).digest('hex').slice(0, 16)}.json`),
    JSON.stringify({ schemaVersion: 1, targetProfile: f.profile, coordinatorProfile: 'coordinator', sourceRepository: linkedWt }), { mode: 0o600 })
  const linkedOwner = (await detectFrozenOwner(linkedHome))!

  const writeSpy = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    expect(await runFrozenOwnerUpdate(linkedOwner, { dryRun: true })).toBe(0)

    // 2. Main repo WITH extensions.worktreeConfig = true + .git/config.worktree
    const wtClean = join(f.root, 'pu-wt-clean')
    const wtDiff = join(f.root, 'pu-wt-diff')
    const wtSsh = join(f.root, 'pu-wt-ssh')
    runGit(f.repository, 'config', 'core.repositoryformatversion', '1')
    runGit(f.repository, 'config', 'extensions.worktreeConfig', 'true')
    const wtCfg = join(f.repository, '.git', 'config.worktree')
    await writeFile(wtCfg, [
      '[filter "wt"]',
      `\tclean = touch ${wtClean}; cat`,
      '\trequired = true',
      '[diff "wt"]',
      `\tcommand = touch ${wtDiff}; true`,
      '',
    ].join('\n'))
    expect(await runFrozenOwnerUpdate(owner, { dryRun: true })).toBe(0)
    await expect(stat(wtClean)).rejects.toMatchObject({ code: 'ENOENT' })
    await expect(stat(wtDiff)).rejects.toMatchObject({ code: 'ENOENT' })

    await writeFile(wtCfg, `[core]\n\tsshCommand = touch ${wtSsh}; false\n`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toThrow(/core\.sshCommand/i)
    await expect(stat(wtSsh)).rejects.toMatchObject({ code: 'ENOENT' })
  } finally {
    writeSpy.mockRestore()
  }
})

test('defaultPorts rejects subsection credential.<url>.helper (direct, [include], and .git/config.worktree) while allowing credential.<url>.useHttpPath', async () => {
  const f = await fixture()
  const owner = (await detectFrozenOwner(f.home))!
  const cleanEnv = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: f.root, LANG: 'C', LC_ALL: 'C' }
  const runGit = (...args: string[]) => execFileSync('git', args, { cwd: f.repository, env: cleanEnv, encoding: 'utf8' })
  runGit('init', '-q')
  runGit('symbolic-ref', 'HEAD', 'refs/heads/dev')
  runGit('config', 'user.name', 'Test')
  runGit('config', 'user.email', 'test@example.invalid')
  runGit('remote', 'add', 'origin', 'https://github.com/22-ai-00/dsh-ray.git')
  await writeFile(join(f.repository, 'README.md'), 'clean\n')
  runGit('add', 'README.md')
  runGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')

  // Benign non-helper credential key must not be falsely rejected
  runGit('config', 'credential.https://github.com.useHttpPath', 'true')

  const directCredMarker = join(f.root, 'pu-sub-cred-direct')
  const incCredMarker = join(f.root, 'pu-sub-cred-inc')
  const wtCredMarker = join(f.root, 'pu-sub-cred-wt')
  const incFile = join(f.root, 'sub-cred-inc.gitconfig')

  const writeSpy = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    expect(await runFrozenOwnerUpdate(owner, { dryRun: true })).toBe(0)

    // 1. Direct .git/config [credential "https://github.com"] helper
    runGit('config', 'credential.https://github.com.helper', `!touch ${directCredMarker}; false`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toSatisfy(
      err => err instanceof PurgeError && /credential\.https:\/\/github\.com\.helper/i.test(err.message),
    )
    await expect(stat(directCredMarker)).rejects.toMatchObject({ code: 'ENOENT' })
    runGit('config', '--unset-all', 'credential.https://github.com.helper')

    // 2. Included [credential "http://127.0.0.1:8080"] helper via [include]
    await writeFile(incFile, `[credential "http://127.0.0.1:8080"]\n\thelper = !touch ${incCredMarker}; false\n`)
    runGit('config', 'include.path', incFile)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toSatisfy(
      err => err instanceof PurgeError && /credential\.http:\/\/127\.0\.0\.1:8080\.helper/i.test(err.message),
    )
    await expect(stat(incCredMarker)).rejects.toMatchObject({ code: 'ENOENT' })
    runGit('config', '--unset-all', 'include.path')

    // 3. Worktree config [credential "https://github.com"] helper via .git/config.worktree
    runGit('config', 'core.repositoryformatversion', '1')
    runGit('config', 'extensions.worktreeConfig', 'true')
    await writeFile(join(f.repository, '.git', 'config.worktree'), `[credential "https://github.com"]\n\thelper = !touch ${wtCredMarker}; false\n`)
    await expect(runFrozenOwnerUpdate(owner, { dryRun: false })).rejects.toSatisfy(
      err => err instanceof PurgeError && /credential\.https:\/\/github\.com\.helper/i.test(err.message),
    )
    await expect(stat(wtCredMarker)).rejects.toMatchObject({ code: 'ENOENT' })
  } finally {
    writeSpy.mockRestore()
  }
})

const posixPtyAvailable = process.platform !== 'win32' && (() => {
  try {
    return spawnSync('python3', ['-c', 'import pty, os; m, s = pty.openpty(); os.close(m); os.close(s)'], {
      stdio: 'ignore',
    }).status === 0
  } catch {
    return false
  }
})()

test('defaultPorts.run passes --no-pager on every git invocation', async () => {
  if (process.platform === 'win32') {
    const res = defaultPorts.run('git', ['--version'])
    expect(res.status).toBe(0)
    return
  }
  const f = await fixture()
  const owner = (await detectFrozenOwner(f.home))!
  const cleanEnv = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: f.root, LANG: 'C', LC_ALL: 'C' }
  const runGit = (...args: string[]) => execFileSync('git', args, { cwd: f.repository, env: cleanEnv, encoding: 'utf8' })
  runGit('init', '-q')
  runGit('symbolic-ref', 'HEAD', 'refs/heads/dev')
  runGit('config', 'user.name', 'Test')
  runGit('config', 'user.email', 'test@example.invalid')
  runGit('remote', 'add', 'origin', 'https://github.com/22-ai-00/dsh-ray.git')
  await writeFile(join(f.repository, 'README.md'), 'clean\n')
  runGit('add', 'README.md')
  runGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')

  const realGit = execFileSync('which', ['git'], { env: cleanEnv, encoding: 'utf8' }).trim()
  const shimDir = join(f.root, 'shim-bin')
  const argsLog = join(f.root, 'git-args.jsonl')
  await mkdir(shimDir, { recursive: true })
  const shimPath = join(shimDir, 'git')
  await writeFile(shimPath, [
    `#!${process.execPath}`,
    "import { appendFileSync } from 'node:fs'",
    "import { spawnSync } from 'node:child_process'",
    `appendFileSync(${JSON.stringify(argsLog)}, JSON.stringify(process.argv.slice(2)) + '\\n')`,
    `const r = spawnSync(${JSON.stringify(realGit)}, process.argv.slice(2), { stdio: 'inherit' })`,
    'process.exit(r.status ?? 1)',
    '',
  ].join('\n'))
  await chmod(shimPath, 0o755)

  const writeSpy = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
  try {
    vi.stubEnv('PATH', `${shimDir}:${process.env.PATH ?? '/usr/bin:/bin'}`)
    const direct = defaultPorts.run('git', ['status', '--porcelain=v1'], f.repository)
    expect(direct.status).toBe(0)
    expect(await runFrozenOwnerUpdate(owner, { dryRun: true })).toBe(0)
  } finally {
    vi.unstubAllEnvs()
    writeSpy.mockRestore()
  }

  const loggedCalls = (await readFile(argsLog, 'utf8'))
    .trim()
    .split('\n')
    .filter(Boolean)
    .map(line => JSON.parse(line) as string[])
  expect(loggedCalls.length).toBeGreaterThanOrEqual(4)
  for (const callArgs of loggedCalls) {
    expect(callArgs[0]).toBe('--no-pager')
  }
})

test.skipIf(!posixPtyAvailable)('defaultPorts neutralizes repo-local and [include] pager.fetch/pager.merge/core.pager on a real TTY PTY', async () => {
  const f = await fixture()
  const owner = (await detectFrozenOwner(f.home))!
  const cleanEnv = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: f.root, LANG: 'C', LC_ALL: 'C' }
  const runGit = (...args: string[]) => execFileSync('git', args, { cwd: f.repository, env: cleanEnv, encoding: 'utf8' })
  runGit('init', '-q')
  runGit('symbolic-ref', 'HEAD', 'refs/heads/dev')
  runGit('config', 'user.name', 'Test')
  runGit('config', 'user.email', 'test@example.invalid')
  runGit('remote', 'add', 'origin', 'https://github.com/22-ai-00/dsh-ray.git')
  await writeFile(join(f.repository, 'README.md'), 'clean\n')
  runGit('add', 'README.md')
  runGit('-c', 'commit.gpgsign=false', 'commit', '-qm', 'init')

  let proxyHits = 0
  const proxyServer = createServer((_req, res) => {
    proxyHits += 1
    res.writeHead(502)
    res.end('Bad Gateway')
  })
  proxyServer.on('connect', (_req, socket) => {
    proxyHits += 1
    socket.write('HTTP/1.1 502 Bad Gateway\r\n\r\n')
    socket.destroy()
  })
  await new Promise<void>((resolvePromise, rejectPromise) => {
    proxyServer.once('error', rejectPromise)
    proxyServer.listen(0, '127.0.0.1', () => resolvePromise())
  })

  try {
    const address = proxyServer.address()
    if (address === null || typeof address === 'string') throw new Error('expected TCP server address')
    const proxyUrl = `http://127.0.0.1:${address.port}`

    const directFetchSentinel = join(f.root, 'pty-direct-pager-fetch')
    const directMergeSentinel = join(f.root, 'pty-direct-pager-merge')
    const directCorePagerSentinel = join(f.root, 'pty-direct-core-pager')
    const includeFetchSentinel = join(f.root, 'pty-include-pager-fetch')
    const includeFile = join(f.root, 'pager-inc.gitconfig')
    await writeFile(includeFile, `[pager]\n\tfetch = touch ${includeFetchSentinel}\n`)

    runGit('config', 'http.proxy', proxyUrl)
    runGit('config', 'pager.fetch', `touch ${directFetchSentinel}`)
    runGit('config', 'pager.merge', `touch ${directMergeSentinel}`)
    runGit('config', 'core.pager', `touch ${directCorePagerSentinel}`)

    const testDir = dirname(fileURLToPath(import.meta.url))
    const programUpdateUrl = pathToFileURL(resolve(testDir, '../src/program-update.ts')).href
    const purgeUrl = pathToFileURL(resolve(testDir, '../src/purge.ts')).href
    const driverPath = join(f.root, 'pty-driver.mjs')
    await writeFile(driverPath, [
      `import { execFileSync } from 'node:child_process'`,
      `import { runFrozenOwnerUpdate } from ${JSON.stringify(programUpdateUrl)}`,
      `import { PurgeError } from ${JSON.stringify(purgeUrl)}`,
      'if (process.stdout.isTTY !== true) {',
      "  console.error('expected real TTY stdout inside PTY')",
      '  process.exit(2)',
      '}',
      `const owner = ${JSON.stringify(owner)}`,
      `const cleanEnv = ${JSON.stringify(cleanEnv)}`,
      `const includeFile = ${JSON.stringify(includeFile)}`,
      'async function expectFetchFailure(label) {',
      '  try {',
      '    await runFrozenOwnerUpdate(owner, { dryRun: false })',
      "    console.error(label + ': expected runFrozenOwnerUpdate to fail on 502 proxy')",
      '    process.exit(3)',
      '  } catch (error) {',
      '    if (!(error instanceof PurgeError) || !/git fetch 退出码/.test(error.message)) {',
      '      console.error(label, error)',
      '      process.exit(4)',
      '    }',
      '  }',
      '}',
      "await expectFetchFailure('direct')",
      "execFileSync('git', ['config', '--unset-all', 'pager.fetch'], { cwd: owner.repository, env: cleanEnv })",
      "execFileSync('git', ['config', 'include.path', includeFile], { cwd: owner.repository, env: cleanEnv })",
      "await expectFetchFailure('include')",
      '',
    ].join('\n'))

    const ptyRunner = [
      'import os, pty, select, subprocess, sys',
      'master, slave = pty.openpty()',
      'proc = subprocess.Popen(sys.argv[1:], stdin=slave, stdout=slave, stderr=slave, start_new_session=True, close_fds=True)',
      'os.close(slave)',
      'chunks = []',
      'while True:',
      '    r, _, _ = select.select([master], [], [], 0.2)',
      '    if r:',
      '        try:',
      '            data = os.read(master, 4096)',
      '        except OSError:',
      '            break',
      '        if not data:',
      '            break',
      '        chunks.append(data)',
      '    elif proc.poll() is not None:',
      '        break',
      'rc = proc.wait()',
      'os.close(master)',
      'sys.stdout.buffer.write(b"".join(chunks))',
      'sys.exit(rc)',
    ].join('\n')

    const result = await new Promise<{ status: number | null; stdout: string; stderr: string }>((resolvePromise, rejectPromise) => {
      const child = spawn('python3', ['-c', ptyRunner, process.execPath, driverPath], {
        env: cleanEnv,
        stdio: ['ignore', 'pipe', 'pipe'],
      })
      const stdoutChunks: Buffer[] = []
      const stderrChunks: Buffer[] = []
      child.stdout.on('data', (chunk: Buffer) => stdoutChunks.push(chunk))
      child.stderr.on('data', (chunk: Buffer) => stderrChunks.push(chunk))
      const timer = setTimeout(() => {
        child.kill('SIGKILL')
        rejectPromise(new Error(`PTY runner timed out\nstdout:\n${Buffer.concat(stdoutChunks).toString('utf8')}\nstderr:\n${Buffer.concat(stderrChunks).toString('utf8')}`))
      }, 30_000)
      child.once('error', error => {
        clearTimeout(timer)
        rejectPromise(error)
      })
      child.once('close', code => {
        clearTimeout(timer)
        resolvePromise({
          status: code,
          stdout: Buffer.concat(stdoutChunks).toString('utf8'),
          stderr: Buffer.concat(stderrChunks).toString('utf8'),
        })
      })
    })
    expect(result.status, `PTY stdout/stderr:\n${result.stdout}\n${result.stderr}`).toBe(0)
    expect(proxyHits).toBeGreaterThan(0)
    for (const sentinel of [directFetchSentinel, directMergeSentinel, directCorePagerSentinel, includeFetchSentinel]) {
      await expect(stat(sentinel)).rejects.toMatchObject({ code: 'ENOENT' })
    }
  } finally {
    await new Promise<void>(resolvePromise => proxyServer.close(() => resolvePromise()))
  }
})
