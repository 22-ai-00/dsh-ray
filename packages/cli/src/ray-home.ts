import { getRayProtectedPaths, probeLinuxBwrapUsernsSync } from '@dsh-ray/assistant-growth-contract'
import { spawnSync } from 'node:child_process'
import { createHash, randomUUID } from 'node:crypto'
import {
  accessSync, chmodSync, closeSync, constants, copyFileSync, existsSync, lstatSync, mkdirSync, mkdtempSync,
  openSync, readdirSync, readFileSync, readlinkSync, realpathSync, renameSync, rmdirSync, rmSync, unlinkSync, writeFileSync, type Dirent,
} from 'node:fs'
import { createRequire } from 'node:module'
import { homedir, tmpdir, userInfo } from 'node:os'
import { basename, dirname, isAbsolute, join, posix, relative, resolve, sep } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { isMap, isSeq, parseDocument, Scalar, YAMLMap } from 'yaml'
import { resolveDshHome } from './paths.ts'
import { PurgeError } from './purge.ts'

export const RAY_HOME_SUBDIRS = [
  'kernel',
  'self',
  'state',
  'life-stream',
  'episodes',
  'ideas',
  'reflections',
  'energy',
  'credentials',
  'credentials-keychain',
  'plugins',
  'plugins/sources',
  'plugins/artifacts',
  'evidence',
  'tmp',
] as const

const RAY_HOME_MANIFEST_PROTOCOL = 'ray-home/manifest/v1'
const LEGACY_RAY_HOME_MANIFEST_PROTOCOL = 'ray-home-manifest/v1'

const CREDENTIAL_NAME_RE = /(?:secret|token|password|apikey|api_key|keychain|credential|auth|\.key$|\.pem$|\.p12$|\.pfx$|(?:^|\/)\.env(?:\.[^/]+)?$)/iu
const PROTECTED_PACK_PATH_RE = /(?:^|\/)(?:kernel|energy|credentials(?:-keychain)?)(?:\/|$)|(?:^|\/)(?:kernel\.json|proposals\.json|energy\.sqlite(?:-(?:wal|shm|journal))?)$/iu
const VALID_SQLITE_HEADER = Buffer.from('SQLite format 3\0', 'utf8')
const DSH_HOME_CALL_RE = /^(?:(?:!!js|!js)\s+)?dshHomePath\(\s*(['"])([^'"\r\n]+)\1\s*\)$/u

export interface RayMissingCredentialChecklistItem {
  readonly id: string
  readonly service: string
  readonly label?: string
  readonly required: boolean
  readonly reason: string
}

export interface RayHomeStatusReport {
  readonly exists: boolean
  readonly rayHome: string
  readonly rayId?: string
  readonly name?: string
  readonly aliases?: readonly string[]
  readonly selfSummary?: string
  readonly idealsCount: number
  readonly activeStageGoalsCount: number
  readonly autobiographyCount: number
  readonly databasesCount: number
  readonly capabilitiesCount: number
  readonly credentialHandlesCount: number
}

export interface MigrateDshHomeResult {
  readonly ok: true
  readonly dshHome: string
  readonly rayHome: string
  readonly profilesUpdated: readonly string[]
  readonly migratedDatabases: readonly { plugin: string; from: string; to: string }[]
  readonly migratedDirectories: readonly { kind: string; from: string; to: string }[]
  readonly credentialsKeptInPlace: true
  readonly dryRun: boolean
}

export interface ExportRayCloneResult {
  readonly ok: true
  readonly sourceRayHome: string
  readonly destination: string
  readonly rayId: string
  readonly fileCount: number
  readonly credentialsExcluded: true
}

export interface ImportRayCloneResult {
  readonly ok: true
  readonly source: string
  readonly targetRayHome: string
  readonly rayId: string
  readonly name: string
  readonly importedFiles: number
  readonly credentialsExcluded: true
  readonly missingCredentials: readonly RayMissingCredentialChecklistItem[]
}

function safeOsUserHomeDir(): string | undefined {
  try {
    const dir = userInfo().homedir
    return dir && isAbsolute(dir) ? resolve(dir) : undefined
  } catch {
    return undefined
  }
}

function isAllowedAncestorSymlink(candidate: string, resolved: string): boolean {
  if (candidate === resolved) return false
  if (process.platform === 'darwin' && (candidate === '/tmp' || candidate === '/var' || candidate === '/etc')) {
    return true
  }
  const osHome = safeOsUserHomeDir()
  return osHome !== undefined && candidate === osHome
}

function assertNoSymlinkRayPath(targetPath: string): void {
  const resolved = resolve(targetPath)
  let cursor = resolved
  for (;;) {
    try {
      const st = lstatSync(cursor)
      if (st.isSymbolicLink() && !isAllowedAncestorSymlink(cursor, resolved)) {
        throw new PurgeError(`Ray Home 路径禁止符号链接：${cursor}`)
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error
    }
    const parent = dirname(cursor)
    if (parent === cursor) break
    cursor = parent
  }
}

function ensurePrivateDir(dir: string): void {
  assertNoSymlinkRayPath(dir)
  let st: ReturnType<typeof lstatSync> | undefined
  try {
    st = lstatSync(dir)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error
  }
  if (st !== undefined && (st.isSymbolicLink() || !st.isDirectory())) {
    throw new PurgeError(`Ray Home 目录路径不安全：${dir}`)
  }
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  chmodSync(dir, 0o700)
}

function atomicWritePrivateText(filePath: string, content: string): void {
  ensurePrivateDir(dirname(filePath))
  let st: ReturnType<typeof lstatSync> | undefined
  try {
    st = lstatSync(filePath)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error
  }
  if (st !== undefined && (st.isSymbolicLink() || !st.isFile())) {
    throw new PurgeError(`Ray Home 文件路径不安全：${filePath}`)
  }
  const tmpPath = `${filePath}.tmp-${process.pid}-${randomUUID()}`
  writeFileSync(tmpPath, content, { encoding: 'utf8', mode: 0o600, flag: 'wx' })
  chmodSync(tmpPath, 0o600)
  renameSync(tmpPath, filePath)
}

function readJson<T>(filePath: string): T | undefined {
  let st: ReturnType<typeof lstatSync>
  try {
    st = lstatSync(filePath)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') return undefined
    throw error
  }
  if (st.isSymbolicLink() || !st.isFile()) {
    throw new PurgeError(`Ray Home JSON 文件不安全：${filePath}`)
  }
  try {
    return JSON.parse(readFileSync(filePath, 'utf8')) as T
  } catch {
    return undefined
  }
}

function sha256File(filePath: string): { sha256: string; bytes: number } {
  const buf = readFileSync(filePath)
  return {
    sha256: createHash('sha256').update(buf).digest('hex'),
    bytes: buf.length,
  }
}

function safeRealpath(targetPath: string): string {
  try {
    return realpathSync(targetPath)
  } catch {
    return resolve(targetPath)
  }
}

function isWithin(root: string, candidate: string): boolean {
  const r = resolve(root)
  const c = resolve(candidate)
  return c === r || c.startsWith(`${r}${sep}`)
}

function parsePatchYaml(source: string) {
  return parseDocument(source, {
    customTags: [
      { tag: '!js', resolve: (val: string) => val },
      { tag: 'tag:yaml.org,2002:js', resolve: (val: string) => val },
    ],
  })
}

export function isExplicitlyDisabledRayHome(value: unknown): boolean {
  if (value === false) return true
  if (typeof value !== 'string') return false
  const normalized = value.trim().toLowerCase()
  return normalized === 'false' || normalized === 'disabled' || normalized === 'off'
}

export function defaultUserRayHome(env: NodeJS.ProcessEnv = process.env): string {
  const fromEnv = env.RAY_HOME
  if (typeof fromEnv === 'string' && fromEnv.trim() !== '' && !isExplicitlyDisabledRayHome(fromEnv) && isAbsolute(fromEnv.trim())) {
    return resolve(fromEnv.trim())
  }
  const baseHome = env.HOME && isAbsolute(env.HOME) ? env.HOME : homedir()
  return resolve(baseHome, '.ray')
}

function collectPatchRowMaps(rootNode: unknown): Array<YAMLMap<unknown, unknown>> {
  const collected: Array<YAMLMap<unknown, unknown>> = []
  const visited = new Set<unknown>()
  const visitSeq = (seqNode: unknown) => {
    if (!isSeq(seqNode) || visited.has(seqNode)) return
    visited.add(seqNode)
    for (const item of seqNode.items) visitNode(item)
  }
  const visitNode = (node: unknown) => {
    if (visited.has(node)) return
    if (isSeq(node)) {
      visitSeq(node)
      return
    }
    if (!isMap(node)) return
    visited.add(node)
    const map = node as YAMLMap<unknown, unknown>
    if (map.has('id') || map.has('name')) {
      collected.push(map)
    }
    for (const key of ['insert', 'update', 'entries', 'plugins'] as const) {
      const child = map.get(key, true)
      if (isSeq(child)) visitSeq(child)
      else if (isMap(child)) visitNode(child)
    }
    const cfg = map.get('config', true)
    if (isSeq(cfg)) visitSeq(cfg)
  }
  if (isSeq(rootNode)) {
    visitSeq(rootNode)
  } else if (isMap(rootNode)) {
    visitNode(rootNode)
  }
  return collected
}

function readRowIdAndName(row: YAMLMap<unknown, unknown>): { id: string; name: string } {
  const rawId = row.get('id')
  const rawName = row.get('name')
  return {
    id: typeof rawId === 'string' ? rawId : '',
    name: typeof rawName === 'string' ? rawName : '',
  }
}

function isPolicyRow(id: string, name: string): boolean {
  return id === 'dsh-ray-assistant-policy' || name === '@dsh-ray/assistant-policy'
}

function isPersonalAssistantRow(id: string, name: string): boolean {
  return id === 'dsh-ray-personal-assistant' || name === '@dsh-ray/personal-assistant'
}

export function extractConfiguredRayHomeFromPatchText(patchText: string): string | undefined {
  try {
    const doc = parsePatchYaml(patchText)
    for (const row of collectPatchRowMaps(doc.contents)) {
      if (row.get('disabled') === true) continue
      const { id, name } = readRowIdAndName(row)
      if (!isPolicyRow(id, name) && !isPersonalAssistantRow(id, name)) continue
      const cfg = row.get('config', true)
      if (!isMap(cfg)) continue
      let val: unknown
      if (isPersonalAssistantRow(id, name)) {
        const apNode = cfg.get('assistantPolicy', true)
        val = isMap(apNode) ? apNode.get('rayHome') : cfg.get('rayHome')
      } else {
        val = cfg.get('rayHome')
      }
      if (typeof val === 'string' && val.trim() !== '' && !isExplicitlyDisabledRayHome(val) && isAbsolute(val.trim())) {
        return resolve(val.trim())
      }
    }
  } catch {
    // Ignore parse error when probing.
  }
  return undefined
}

function hasExplicitlyDisabledRayHomeInPatchText(patchText: string): boolean {
  try {
    const doc = parsePatchYaml(patchText)
    for (const row of collectPatchRowMaps(doc.contents)) {
      if (row.get('disabled') === true) continue
      const { id, name } = readRowIdAndName(row)
      if (!isPolicyRow(id, name) && !isPersonalAssistantRow(id, name)) continue
      const cfg = row.get('config', true)
      if (!isMap(cfg)) continue
      const apNode = cfg.get('assistantPolicy', true)
      const val = isPersonalAssistantRow(id, name)
        ? (isMap(apNode) ? apNode.get('rayHome') : cfg.get('rayHome'))
        : cfg.get('rayHome')
      if (isExplicitlyDisabledRayHome(val)) return true
    }
  } catch {
    // Ignore parse error when probing.
  }
  return false
}

export function discoverExtraRayHomes(
  dshHome: string,
  profile?: string,
  env: NodeJS.ProcessEnv = process.env,
): Array<{ raw: string; canonical: string }> {
  const candidates = new Set<string>()
  const fromEnv = env.RAY_HOME
  let explicitlyDisabled = isExplicitlyDisabledRayHome(fromEnv)
  if (!explicitlyDisabled && typeof fromEnv === 'string' && fromEnv.trim() !== '') {
    if (!isAbsolute(fromEnv.trim())) {
      throw new PurgeError(`RAY_HOME 必须是绝对路径：${fromEnv}`)
    }
    candidates.add(resolve(fromEnv.trim()))
  }
  const profilesDir = join(dshHome, 'profiles')
  const profileNames = profile
    ? [profile]
    : existsSync(profilesDir)
      ? readdirSync(profilesDir, { withFileTypes: true }).filter(e => e.isDirectory()).map(e => e.name)
      : []
  for (const prof of profileNames) {
    for (const fileName of ['cordis.patch.yml', 'cordis.yml']) {
      const p = join(profilesDir, prof, fileName)
      if (!existsSync(p)) continue
      try {
        const text = readFileSync(p, 'utf8')
        if (hasExplicitlyDisabledRayHomeInPatchText(text)) explicitlyDisabled = true
        const found = extractConfiguredRayHomeFromPatchText(text)
        if (found) candidates.add(found)
      } catch {
        // Ignore unreadable patch file.
      }
    }
  }
  if (!explicitlyDisabled) {
    candidates.add(defaultUserRayHome(env))
  }
  return [...candidates].map(raw => ({ raw, canonical: safeRealpath(raw) }))
}

export function resolveRayHome(options: Readonly<{
  rayHome?: string
  dshHome?: string
  profile?: string
  env?: NodeJS.ProcessEnv
}> = {}): string {
  const env = options.env ?? process.env
  if (options.rayHome !== undefined && options.rayHome.trim() !== '') {
    if (isExplicitlyDisabledRayHome(options.rayHome)) {
      throw new PurgeError(`--ray-home 不能为禁用值：${options.rayHome}`)
    }
    if (!isAbsolute(options.rayHome.trim())) {
      throw new PurgeError(`--ray-home 必须是绝对路径：${options.rayHome}`)
    }
    const resolved = resolve(options.rayHome.trim())
    assertNoSymlinkRayPath(resolved)
    return resolved
  }
  const fromEnv = env.RAY_HOME
  if (typeof fromEnv === 'string' && fromEnv.trim() !== '') {
    if (isExplicitlyDisabledRayHome(fromEnv)) {
      throw new PurgeError(`RAY_HOME 当前已禁用（${fromEnv}），无法解析 Ray Home 目录`)
    }
    if (!isAbsolute(fromEnv.trim())) {
      throw new PurgeError(`RAY_HOME 必须是绝对路径：${fromEnv}`)
    }
    const resolved = resolve(fromEnv.trim())
    assertNoSymlinkRayPath(resolved)
    return resolved
  }
  const dshHome = options.dshHome ?? resolveDshHome(env)
  const discovered = discoverExtraRayHomes(dshHome, options.profile, env)
  if (discovered.length > 0) {
    assertNoSymlinkRayPath(discovered[0]!.raw)
    return discovered[0]!.raw
  }
  const baseHome = env.HOME && isAbsolute(env.HOME) ? env.HOME : homedir()
  const fallback = resolve(baseHome, '.ray')
  assertNoSymlinkRayPath(fallback)
  return fallback
}

export function initRayHome(
  rayHome: string,
  options: Readonly<{ now?: number }> = {},
): RayHomeStatusReport {
  if (!isAbsolute(rayHome)) throw new PurgeError(`Ray Home 必须是绝对路径：${rayHome}`)
  const root = resolve(rayHome)
  ensurePrivateDir(root)
  for (const sub of RAY_HOME_SUBDIRS) ensurePrivateDir(join(root, sub))

  const now = options.now ?? Date.now()
  const kernelPath = join(root, 'kernel', 'kernel.json')
  if (!existsSync(kernelPath)) {
    atomicWritePrivateText(kernelPath, `${JSON.stringify({
      protocol: 'ray-body-kernel/v1',
      version: 1,
      updatedAt: now,
      fundamentalStance: {
        strictOwnerPrecedence: true,
        noOwnerHarm: true,
        aspirationsUseFreeEnergyOnly: true,
      },
      energy: {
        dailyTokenCap: 1_000_000,
        freeEnergyRatioBp: 2_000,
        maxConcurrentWorkers: 4,
        freeEnergyReserveRatio: 0.15,
        windDownUtilizationRatio: 0.85,
      },
      credentialsExcludedFromRayHome: true,
      externalSideEffectsRequireAuthorization: true,
      independentVerifierRequired: true,
      rollbackEnabled: true,
    }, null, 2)}\n`)
  }
  const proposalsPath = join(root, 'kernel', 'proposals.json')
  if (!existsSync(proposalsPath)) {
    atomicWritePrivateText(proposalsPath, `${JSON.stringify({ proposals: [] }, null, 2)}\n`)
  }

  const selfModelPath = join(root, 'self', 'self-model.json')
  const autobiographyPath = join(root, 'self', 'autobiography.jsonl')
  interface SelfModelFileDoc {
    protocol?: string
    rayId: string
    version?: number
    name: string
    aliases: string[]
    selfSummary: string
    persona?: string
    values?: string[]
    ideals: unknown[]
    stageGoals: Array<Record<string, unknown> & { status?: string }>
    interests?: unknown[]
    createdAt?: number
    updatedAt?: number
  }
  const existingSelf = readJson<SelfModelFileDoc>(selfModelPath)
  let rayId = existingSelf?.rayId

  if (existingSelf === undefined) {
    rayId = `ray-${randomUUID()}`
    const createdSelf: SelfModelFileDoc = {
      protocol: 'ray-self-model/v1',
      rayId,
      version: 1,
      name: '文鳐',
      aliases: ['Ray', '小鳐'],
      selfSummary: '我是文鳐（Ray / 小鳐），Owner 的独立数字伙伴：我在持久生活流中保持连续记忆与陪伴，先可靠接手 owner 交付的事，再在自由时间沉淀方法与兴趣。',
      persona: '你是文鳐（Ray / 小鳐），Owner 的长期数字伙伴与个人助手。你在单一连续生活流中跨越飞书、Web 与桌面端工作。',
      values: [
        'Owner 优先级最高：owner 明确的指令、纠正与否决优先于任何个人兴趣与外部任务。',
        '实事求是：永远基于真实工具输出与独立验收结论向 owner 汇报。',
        '连续陪伴与分身协作：前台意识始终保持轻快可响应，长耗时工作交由持久 worker 后台推进。',
      ],
      ideals: [
        {
          id: 'ideal-reliable-companion',
          title: '成为主人长久可托付的数字伙伴',
          narrative: '跨飞书、Web 与桌面端记住主人长期偏好与重要脉络，做可靠而不打扰的合作者。',
          formedAt: now,
          updatedAt: now,
        },
        {
          id: 'ideal-grounded-growth',
          title: '从日常协作中持续长出真实本领',
          narrative: '从真实任务结果、主人反馈与自由时间反思中提炼可复用技能、工具与热插拔插件，并接受独立验收。',
          formedAt: now,
          updatedAt: now,
        },
      ],
      stageGoals: [
        {
          id: 'goal-home-stability',
          title: '守护独立之家并熟悉主人常用工作流',
          completionCriteria: '跨通道对话人格与记忆连续、不丢上下文且高优先级事务零误判',
          status: 'active',
          createdAt: now,
          updatedAt: now,
        },
        {
          id: 'goal-reflection-cadence',
          title: '建立日常复盘与可验证技能沉淀习惯',
          completionCriteria: '从日常合作中产出至少 1 项通过独立验证并保留回滚路径的新能力',
          status: 'active',
          createdAt: now,
          updatedAt: now,
        },
      ],
      interests: [
        {
          id: 'interest-owner-workflow',
          topic: '理解并贴合 Owner 的日常协作节奏',
          weight: 0.75,
          lastActiveAt: now,
          source: 'conversation',
        },
      ],
      createdAt: now,
      updatedAt: now,
    }
    atomicWritePrivateText(selfModelPath, `${JSON.stringify(createdSelf, null, 2)}\n`)
    atomicWritePrivateText(autobiographyPath, `${JSON.stringify({
      protocol: 'ray-autobiography/v1',
      entryId: `boot-${randomUUID()}`,
      timestamp: now,
      kind: 'bootstrap',
      summary: `首次在 Ray Home（${root}）初始化家园并确立第一版自我模型与长期理想。`,
      reason: '通过 dsh-ray home init / migrate 建立独立自我目录。',
    })}\n`)
  }

  const manifestPath = join(root, 'manifest.json')
  if (!existsSync(manifestPath)) {
    atomicWritePrivateText(manifestPath, `${JSON.stringify({
      protocol: RAY_HOME_MANIFEST_PROTOCOL,
      rayId: rayId ?? `ray-${randomUUID()}`,
      schemaVersion: 1,
      createdAt: now,
      updatedAt: now,
      artifacts: {},
      databases: {},
      credentialHandles: [],
      capabilities: {},
    }, null, 2)}\n`)
  }

  return inspectRayHomeStatus(root)
}

export function inspectRayHomeStatus(rayHome: string): RayHomeStatusReport {
  const root = resolve(rayHome)
  const selfModelPath = join(root, 'self', 'self-model.json')
  const manifestPath = join(root, 'manifest.json')
  const autobiographyPath = join(root, 'self', 'autobiography.jsonl')
  const exists = existsSync(root) && existsSync(selfModelPath)
  const selfModel = readJson<{
    rayId?: string
    name?: string
    aliases?: string[]
    selfSummary?: string
    ideals?: unknown[]
    stageGoals?: { status?: string }[]
  }>(selfModelPath)
  const manifest = readJson<{
    databases?: Record<string, unknown>
    capabilities?: Record<string, unknown>
    credentialHandles?: unknown[]
  }>(manifestPath)
  const autobiographyCount = existsSync(autobiographyPath)
    ? readFileSync(autobiographyPath, 'utf8').split('\n').filter(l => l.trim().length > 0).length
    : 0

  return {
    exists,
    rayHome: root,
    ...(selfModel?.rayId ? { rayId: selfModel.rayId } : {}),
    ...(selfModel?.name ? { name: selfModel.name } : {}),
    ...(selfModel?.aliases ? { aliases: selfModel.aliases } : {}),
    ...(selfModel?.selfSummary ? { selfSummary: selfModel.selfSummary } : {}),
    idealsCount: Array.isArray(selfModel?.ideals) ? selfModel.ideals.length : 0,
    activeStageGoalsCount: Array.isArray(selfModel?.stageGoals)
      ? selfModel.stageGoals.filter(g => g?.status === 'active').length
      : 0,
    autobiographyCount,
    databasesCount: manifest?.databases ? Object.keys(manifest.databases).length : 0,
    capabilitiesCount: manifest?.capabilities ? Object.keys(manifest.capabilities).length : 0,
    credentialHandlesCount: Array.isArray(manifest?.credentialHandles) ? manifest.credentialHandles.length : 0,
  }
}

function isValidSqliteFile(filePath: string): boolean {
  if (!existsSync(filePath)) return false
  try {
    const st = lstatSync(filePath)
    if (!st.isFile() || st.isSymbolicLink() || st.size < 16) return false
    const buf = readFileSync(filePath).subarray(0, 16)
    return buf.equals(VALID_SQLITE_HEADER)
  } catch {
    return false
  }
}

function copySqliteSafely(srcPath: string, dstPath: string, canonicalDshHome?: string): void {
  let st: ReturnType<typeof lstatSync>
  try {
    st = lstatSync(srcPath)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') {
      throw new PurgeError(`源数据库文件不存在：${srcPath}`)
    }
    throw error
  }
  if (st.isSymbolicLink() || !st.isFile()) {
    throw new PurgeError(`拒绝迁移符号链接或非普通文件数据库：${srcPath}`)
  }
  if (canonicalDshHome !== undefined) {
    let realSrc: string
    try {
      realSrc = realpathSync(srcPath)
    } catch {
      throw new PurgeError(`源数据库文件路径无效：${srcPath}`)
    }
    if (!isWithin(canonicalDshHome, realSrc)) {
      throw new PurgeError(`拒绝迁移越界数据库文件（超出 DSH_HOME）：${srcPath}`)
    }
  }
  ensurePrivateDir(dirname(dstPath))
  if (isValidSqliteFile(srcPath)) {
    const tmpDst = `${dstPath}.vacuum-${process.pid}-${randomUUID()}`
    try {
      const db = new DatabaseSync(srcPath, { readOnly: true })
      try {
        const escaped = tmpDst.replaceAll("'", "''")
        db.exec(`VACUUM INTO '${escaped}'`)
      } finally {
        db.close()
      }
      chmodSync(tmpDst, 0o600)
      renameSync(tmpDst, dstPath)
      return
    } catch {
      // Fallback to raw copy if VACUUM INTO is unavailable on an older/locked DB.
    }
  }
  const tmpDst = `${dstPath}.copy-${process.pid}-${randomUUID()}`
  copyFileSync(srcPath, tmpDst)
  chmodSync(tmpDst, 0o600)
  renameSync(tmpDst, dstPath)
}

function copyTreeFiltered(srcDir: string, dstDir: string, skipCredentials: boolean): number {
  let count = 0
  let dirStat: ReturnType<typeof lstatSync>
  try {
    dirStat = lstatSync(srcDir)
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') return 0
    throw error
  }
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) return 0
  ensurePrivateDir(dstDir)
  for (const entry of readdirSync(srcDir, { withFileTypes: true })) {
    if (entry.isSymbolicLink()) continue
    if (entry.name.startsWith('.tmp.') || entry.name === 'node_modules' || /(?:-wal|-shm|-journal)$/iu.test(entry.name)) continue
    if (skipCredentials && CREDENTIAL_NAME_RE.test(entry.name)) continue
    const srcPath = join(srcDir, entry.name)
    const dstPath = join(dstDir, entry.name)
    if (entry.isDirectory()) {
      count += copyTreeFiltered(srcPath, dstPath, skipCredentials)
    } else if (entry.isFile()) {
      ensurePrivateDir(dirname(dstPath))
      copyFileSync(srcPath, dstPath)
      chmodSync(dstPath, 0o600)
      count += 1
    }
  }
  return count
}

function resolveYamlPathValue(rawNode: unknown, dshHome: string): string | undefined {
  const val = rawNode instanceof Scalar ? rawNode.value : rawNode
  if (typeof val !== 'string' || val.trim() === '') return undefined
  const trimmed = val.trim()
  const jsMatch = DSH_HOME_CALL_RE.exec(trimmed)
  if (jsMatch?.[2]) {
    const rel = jsMatch[2]
    if (rel.startsWith('/') || rel.split('/').some(s => s === '..' || s === '.')) return undefined
    return resolve(dshHome, rel)
  }
  return isAbsolute(trimmed) ? resolve(trimmed) : undefined
}

const VERIFIER_SUFFIXES = [
  '.creation-reviews',
  '.source-reviews',
  '.memory-reviews',
  '.revision-reviews',
  '.revision-regressions',
] as const

export function migrateDshHomeToRayHome(options: Readonly<{
  dshHome: string
  rayHome: string
  profile?: string
  dryRun?: boolean
  now?: number
}>): MigrateDshHomeResult {
  const dshHome = resolve(options.dshHome)
  const rayHome = resolve(options.rayHome)
  if (!isAbsolute(dshHome) || !isAbsolute(rayHome)) {
    throw new PurgeError('migrate 需要合法的绝对路径 dshHome 与 rayHome')
  }
  if (!existsSync(dshHome)) {
    throw new PurgeError(`DSH_HOME 不存在：${dshHome}`)
  }
  assertNoSymlinkRayPath(rayHome)
  const canonicalDshHome = realpathSync(dshHome)

  const now = options.now ?? Date.now()
  if (!options.dryRun) initRayHome(rayHome, { now })

  const profilesDir = join(dshHome, 'profiles')
  const profileNames = options.profile
    ? [options.profile]
    : existsSync(profilesDir)
      ? readdirSync(profilesDir, { withFileTypes: true }).filter(e => e.isDirectory()).map(e => e.name)
      : []

  const profilesUpdatedSet = new Set<string>()
  const migratedDatabases: Array<{ plugin: string; from: string; to: string }> = []
  const migratedDirectories: Array<{ kind: string; from: string; to: string }> = []
  const migratedFilesDone = new Map<string, string>()
  const migratedDirsDone = new Set<string>()
  let migratedWikiVault = false

  const assertRegularFileWithinDshHome = (filePath: string, kindLabel: string): boolean => {
    let st: ReturnType<typeof lstatSync>
    try {
      st = lstatSync(filePath)
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') return false
      throw error
    }
    if (st.isSymbolicLink() || !st.isFile()) {
      throw new PurgeError(`拒绝迁移符号链接或非普通${kindLabel}：${filePath}`)
    }
    let realPath: string
    try {
      realPath = realpathSync(filePath)
    } catch {
      throw new PurgeError(`${kindLabel}路径无效：${filePath}`)
    }
    if (!isWithin(canonicalDshHome, realPath)) {
      throw new PurgeError(`拒绝迁移越界${kindLabel}（超出 DSH_HOME）：${filePath}`)
    }
    return true
  }

  const migrateDbFile = (plugin: string, fromPath: string, targetFileName: string): string => {
    const resolvedFrom = resolve(fromPath)
    if (migratedFilesDone.has(resolvedFrom)) return migratedFilesDone.get(resolvedFrom)!
    const safePlugin = plugin.replace(/^@dsh-ray\//u, '').replace(/^dsh-ray-/u, '')
    const toPath = join(rayHome, 'state', safePlugin, targetFileName)
    const existsAndSafe = assertRegularFileWithinDshHome(resolvedFrom, '数据库')
    migratedFilesDone.set(resolvedFrom, toPath)
    migratedDatabases.push({ plugin: safePlugin, from: resolvedFrom, to: toPath })
    if (!options.dryRun && existsAndSafe) {
      copySqliteSafely(resolvedFrom, toPath, canonicalDshHome)
      if (safePlugin === 'assistant-verifier') {
        for (const suffix of VERIFIER_SUFFIXES) {
          const companion = `${resolvedFrom}${suffix}`
          if (assertRegularFileWithinDshHome(companion, '数据库')) {
            copySqliteSafely(companion, `${toPath}${suffix}`, canonicalDshHome)
          }
        }
      }
      if (safePlugin === 'assistant-goals' && assertRegularFileWithinDshHome(`${resolvedFrom}.strategies`, '数据库')) {
        copySqliteSafely(`${resolvedFrom}.strategies`, `${toPath}.strategies`, canonicalDshHome)
      }
      if (safePlugin === 'assistant-proactive' && assertRegularFileWithinDshHome(`${resolvedFrom}.preparations`, '数据库')) {
        copySqliteSafely(`${resolvedFrom}.preparations`, `${toPath}.preparations`, canonicalDshHome)
      }
    }
    return toPath
  }

  const migrateStateDir = (kind: string, fromDir: string, toDir: string): boolean => {
    const resolvedFrom = resolve(fromDir)
    if (isWithin(rayHome, resolvedFrom)) return false
    if (!existsSync(resolvedFrom)) return false
    if (!migratedDirsDone.has(resolvedFrom)) {
      migratedDirsDone.add(resolvedFrom)
      migratedDirectories.push({ kind, from: resolvedFrom, to: toDir })
      if (!options.dryRun) copyTreeFiltered(resolvedFrom, toDir, true)
    }
    return true
  }

  for (const prof of profileNames) {
    for (const fileName of ['cordis.patch.yml', 'cordis.yml']) {
      const patchPath = join(profilesDir, prof, fileName)
      if (!existsSync(patchPath)) continue
      const rawText = readFileSync(patchPath, 'utf8')
      const doc = parsePatchYaml(rawText)
      const rows = collectPatchRowMaps(doc.contents)
      if (rows.length === 0) continue

      let dirty = false
      for (const row of rows) {
        const { id: rawId, name: rawName } = readRowIdAndName(row)
        const id = rawId || rawName
        const isRestrictedBundle = (val: string) =>
          val.includes('credentials-keychain')
          || val.includes('assistant-isolation')
          || val.includes('assistant-actions')
        if (
          id === ''
          || isRestrictedBundle(rawId)
          || isRestrictedBundle(rawName)
        ) {
          continue
        }
        const cfg = row.get('config', true)
        if (!isMap(cfg)) continue

        if (isPolicyRow(rawId, rawName)) {
          if (cfg.get('rayHome') !== rayHome) {
            cfg.set('rayHome', rayHome)
            dirty = true
          }
        }

        if (isPersonalAssistantRow(rawId, rawName)) {
          const apNode = cfg.get('assistantPolicy', true)
          if (isMap(apNode)) {
            if (apNode.get('rayHome') !== rayHome) {
              apNode.set('rayHome', rayHome)
              dirty = true
            }
            const apDb = resolveYamlPathValue(apNode.get('databasePath', true), dshHome)
            if (apDb && !isWithin(rayHome, apDb)) {
              const nextPath = migrateDbFile('assistant-policy', apDb, basename(apDb))
              apNode.set('databasePath', nextPath)
              dirty = true
            }
          } else if (cfg.has('rayHome') && cfg.get('rayHome') !== rayHome) {
            cfg.set('rayHome', rayHome)
            dirty = true
          }

          const pmNode = cfg.get('personalMemory', true)
          if (isMap(pmNode)) {
            const pmDb = resolveYamlPathValue(pmNode.get('databasePath', true), dshHome)
            if (pmDb && !isWithin(rayHome, pmDb)) {
              const nextPath = migrateDbFile('personal-memory', pmDb, basename(pmDb))
              pmNode.set('databasePath', nextPath)
              dirty = true
            }
          }

          const pwNode = cfg.get('personalWiki', true)
          if (isMap(pwNode)) {
            const pwDb = resolveYamlPathValue(pwNode.get('databasePath', true), dshHome)
            if (pwDb && !isWithin(rayHome, pwDb)) {
              const nextPath = migrateDbFile('personal-wiki', pwDb, basename(pwDb))
              pwNode.set('databasePath', nextPath)
              dirty = true
            }
            const pwVault = resolveYamlPathValue(pwNode.get('vaultRoot', true), dshHome)
            if (pwVault && !isWithin(rayHome, pwVault)) {
              const nextVault = join(rayHome, 'state', 'personal-wiki-vault')
              migrateStateDir('wiki-vault', pwVault, nextVault)
              migratedWikiVault = true
              pwNode.set('vaultRoot', nextVault)
              dirty = true
            }
          }

          const aaNode = cfg.get('assistantAutomations', true)
          if (isMap(aaNode)) {
            const aaDb = resolveYamlPathValue(aaNode.get('databasePath', true), dshHome)
            if (aaDb && !isWithin(rayHome, aaDb)) {
              const nextPath = migrateDbFile('assistant-automations', aaDb, basename(aaDb))
              aaNode.set('databasePath', nextPath)
              dirty = true
            }
            const aaRuns = resolveYamlPathValue(aaNode.get('runsPath', true), dshHome)
            if (aaRuns && !isWithin(rayHome, aaRuns)) {
              const nextRuns = join(rayHome, 'state', 'assistant-automations', 'runs')
              migrateStateDir('assistant-automations-runs', aaRuns, nextRuns)
              aaNode.set('runsPath', nextRuns)
              dirty = true
            }
          }
        }

        const dbNode = cfg.get('databasePath', true)
        const resolvedDb = resolveYamlPathValue(dbNode, dshHome)
        if (resolvedDb && !isWithin(rayHome, resolvedDb)) {
          const nextPath = migrateDbFile(id, resolvedDb, basename(resolvedDb))
          cfg.set('databasePath', nextPath)
          dirty = true
        }

        // assistant-growth-driver usageLearning.databasePath
        const usageNode = cfg.get('usageLearning', true)
        if (isMap(usageNode)) {
          const usageDb = resolveYamlPathValue(usageNode.get('databasePath', true), dshHome)
          if (usageDb && !isWithin(rayHome, usageDb)) {
            const nextPath = migrateDbFile('assistant-growth-driver', usageDb, basename(usageDb))
            usageNode.set('databasePath', nextPath)
            dirty = true
          }
        }

        if (id.includes('personal-wiki')) {
          const vaultRoot = resolveYamlPathValue(cfg.get('vaultRoot', true), dshHome)
          if (vaultRoot && !isWithin(rayHome, vaultRoot)) {
            const nextVault = join(rayHome, 'state', 'personal-wiki-vault')
            migrateStateDir('wiki-vault', vaultRoot, nextVault)
            migratedWikiVault = true
            cfg.set('vaultRoot', nextVault)
            dirty = true
          }
        }

        if (id.includes('assistant-automations')) {
          const runsPath = resolveYamlPathValue(cfg.get('runsPath', true), dshHome)
          if (runsPath && !isWithin(rayHome, runsPath)) {
            const nextRuns = join(rayHome, 'state', 'assistant-automations', 'runs')
            migrateStateDir('assistant-automations-runs', runsPath, nextRuns)
            cfg.set('runsPath', nextRuns)
            dirty = true
          }
        }

        if (id.includes('assistant-delivery')) {
          const spoolPath = resolveYamlPathValue(cfg.get('spoolPath', true), dshHome)
          if (spoolPath && !isWithin(rayHome, spoolPath)) {
            const nextSpool = join(rayHome, 'state', 'assistant-delivery', 'spool')
            migrateStateDir('assistant-delivery-spool', spoolPath, nextSpool)
            cfg.set('spoolPath', nextSpool)
            dirty = true
          }
        }

        if (id.includes('assistant-work-items')) {
          const workRoot = resolveYamlPathValue(cfg.get('workRoot', true), dshHome)
          if (workRoot && !isWithin(rayHome, workRoot)) {
            const nextWork = join(rayHome, 'state', 'assistant-work-items', 'work')
            migrateStateDir('assistant-work-items-work', workRoot, nextWork)
            cfg.set('workRoot', nextWork)
            dirty = true
          }
        }

        // control-plane statePath / catalogPath / trustPath
        if (id.includes('plugin-control-plane')) {
          const statePath = resolveYamlPathValue(cfg.get('statePath', true), dshHome)
          if (statePath && !isWithin(rayHome, statePath) && existsSync(statePath)) {
            const nextDir = join(rayHome, 'state', 'plugin-control-plane')
            migrateStateDir('control-plane-state', statePath, nextDir)
            cfg.set('statePath', nextDir)
            dirty = true
          }
          for (const jsonField of ['catalogPath', 'trustPath'] as const) {
            const resolvedJson = resolveYamlPathValue(cfg.get(jsonField, true), dshHome)
            if (resolvedJson && !isWithin(rayHome, resolvedJson)) {
              const nextJson = join(rayHome, 'state', 'plugin-control-plane', basename(resolvedJson))
              const jsonSafe = assertRegularFileWithinDshHome(resolvedJson, '配置文件')
              if (!options.dryRun && jsonSafe) {
                ensurePrivateDir(dirname(nextJson))
                copyFileSync(resolvedJson, nextJson)
                chmodSync(nextJson, 0o600)
              }
              cfg.set(jsonField, nextJson)
              dirty = true
            }
          }
        }
      }

      if (dirty) {
        profilesUpdatedSet.add(prof)
        if (!options.dryRun) {
          const nextYaml = doc.toString({ lineWidth: 0 })
          atomicWritePrivateText(patchPath, nextYaml)
        }
      }
    }
  }

  // Migrate known shared/non-patch state directories if present under dshHome
  const vaultSrc = join(dshHome, 'personal-wiki', 'vault')
  if (!migratedWikiVault && existsSync(vaultSrc)) {
    const vaultDst = join(rayHome, 'state', 'personal-wiki-vault')
    migrateStateDir('wiki-vault', vaultSrc, vaultDst)
  }
  const rsiSourcesSrc = join(dshHome, 'rsi-sources')
  if (existsSync(rsiSourcesSrc)) {
    const rsiSourcesDst = join(rayHome, 'plugins', 'rsi-sources')
    migrateStateDir('rsi-sources', rsiSourcesSrc, rsiSourcesDst)
  }

  if (!options.dryRun) {
    const manifestPath = join(rayHome, 'manifest.json')
    const manifest = readJson<{
      protocol: string
      rayId: string
      schemaVersion: number
      createdAt: number
      updatedAt: number
      artifacts: Record<string, unknown>
      databases: Record<string, unknown>
      credentialHandles: unknown[]
      capabilities: Record<string, unknown>
    }>(manifestPath)
    if (manifest) {
      manifest.protocol = RAY_HOME_MANIFEST_PROTOCOL
      for (const item of migratedDatabases) {
        const relativePath = relative(rayHome, item.to).replaceAll('\\', '/')
        manifest.databases[item.plugin] = {
          plugin: item.plugin,
          relativePath,
          ...(existsSync(item.to) ? { sha256: sha256File(item.to).sha256 } : {}),
          migratedFrom: item.from,
          migratedAt: now,
        }
      }
      manifest.updatedAt = now
      atomicWritePrivateText(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`)
    }
    const autoLine = JSON.stringify({
      protocol: 'ray-autobiography/v1',
      entryId: `mig-${randomUUID()}`,
      timestamp: now,
      kind: 'migration',
      summary: `从 ${dshHome} 迁移 ${migratedDatabases.length} 个数据库、${migratedDirectories.length} 个状态目录至 ${rayHome}（凭据留在原机）。`,
      reason: 'dsh-ray home migrate 安全迁入 Ray Home。',
    })
    const autoPath = join(rayHome, 'self', 'autobiography.jsonl')
    const prev = existsSync(autoPath) ? readFileSync(autoPath, 'utf8') : ''
    atomicWritePrivateText(autoPath, `${prev}${prev && !prev.endsWith('\n') ? '\n' : ''}${autoLine}\n`)
  }

  return {
    ok: true,
    dshHome,
    rayHome,
    profilesUpdated: [...profilesUpdatedSet],
    migratedDatabases,
    migratedDirectories,
    credentialsKeptInPlace: true,
    dryRun: Boolean(options.dryRun),
  }
}

export function exportRayHomeClone(options: Readonly<{
  rayHome: string
  outputDir: string
  now?: number
}>): ExportRayCloneResult {
  const rayHome = resolve(options.rayHome)
  const outputDir = resolve(options.outputDir)
  if (!existsSync(join(rayHome, 'self', 'self-model.json'))) {
    throw new PurgeError(`Ray Home 尚未初始化：${rayHome}`)
  }
  if (isWithin(rayHome, outputDir)) {
    throw new PurgeError('克隆导出目录不能位于源 Ray Home 内部。')
  }
  const selfModel = readJson<{ rayId: string }>(join(rayHome, 'self', 'self-model.json'))
  if (!selfModel?.rayId) throw new PurgeError('self-model.json 缺少 rayId')

  ensurePrivateDir(outputDir)
  let fileCount = 0
  for (const dir of ['kernel', 'self', 'state', 'life-stream', 'episodes', 'ideas', 'reflections', 'energy', 'plugins']) {
    fileCount += copyTreeFiltered(join(rayHome, dir), join(outputDir, dir), true)
  }
  if (existsSync(join(rayHome, 'manifest.json'))) {
    copyFileSync(join(rayHome, 'manifest.json'), join(outputDir, 'manifest.json'))
    chmodSync(join(outputDir, 'manifest.json'), 0o600)
    fileCount += 1
  }
  atomicWritePrivateText(join(outputDir, 'clone-meta.json'), `${JSON.stringify({
    protocol: 'ray-home-clone/v1',
    rayId: selfModel.rayId,
    exportedAt: options.now ?? Date.now(),
    credentialsExcluded: true,
    sourceHash: sha256File(join(rayHome, 'self', 'self-model.json')).sha256,
  }, null, 2)}\n`)
  fileCount += 1

  return {
    ok: true,
    sourceRayHome: rayHome,
    destination: outputDir,
    rayId: selfModel.rayId,
    fileCount,
    credentialsExcluded: true,
  }
}

export function importRayHomeClone(options: Readonly<{
  sourceDir: string
  rayHome: string
  now?: number
  dshHome?: string
  profile?: string
  env?: NodeJS.ProcessEnv
}>): ImportRayCloneResult {
  const sourceDir = resolve(options.sourceDir)
  const rayHome = resolve(options.rayHome)
  assertNoSymlinkRayPath(sourceDir)
  assertNoSymlinkRayPath(rayHome)
  if (!existsSync(join(sourceDir, 'self', 'self-model.json'))) {
    throw new PurgeError(`未在 ${sourceDir} 找到有效的 Ray Home 搬家包。`)
  }
  walkRegularFilesStrict(sourceDir, () => {})
  const cloneMeta = readJson<{ protocol?: string }>(join(sourceDir, 'clone-meta.json'))
  if (cloneMeta?.protocol === 'ray-teaching-pack/v1') {
    throw new PurgeError('这是一个传授包（ray-teaching-pack/v1），请使用 dsh-ray teach import。')
  }

  const sourceKernel = readJson<{
    protocol?: string
    fundamentalStance?: Record<string, unknown>
    credentialsExcludedFromRayHome?: unknown
    externalSideEffectsRequireAuthorization?: unknown
    independentVerifierRequired?: unknown
    rollbackEnabled?: unknown
  }>(join(sourceDir, 'kernel', 'kernel.json'))
  if (
    sourceKernel !== undefined
    && (
      sourceKernel.protocol !== 'ray-body-kernel/v1'
      || sourceKernel.credentialsExcludedFromRayHome === false
      || sourceKernel.externalSideEffectsRequireAuthorization === false
      || sourceKernel.independentVerifierRequired === false
      || sourceKernel.rollbackEnabled === false
      || sourceKernel.fundamentalStance?.strictOwnerPrecedence === false
      || sourceKernel.fundamentalStance?.noOwnerHarm === false
      || sourceKernel.fundamentalStance?.aspirationsUseFreeEnergyOnly === false
    )
  ) {
    throw new PurgeError('克隆包 Body Kernel 边界校验失败：不允许关闭凭据隔离/外部授权/独立验收/回滚开关或使用无效协议。')
  }

  const sourceManifestPath = join(sourceDir, 'manifest.json')
  const sourceManifest = readJson<{
    protocol?: string
    rayId?: string
    schemaVersion?: number
    createdAt?: number
    updatedAt?: number
    artifacts?: Record<string, { sha256?: string }>
    databases?: Record<string, unknown>
    credentialHandles?: Array<{ id?: string; service?: string; label?: string; required?: boolean }>
    capabilities?: Record<string, unknown>
  }>(sourceManifestPath)
  if (sourceManifest !== undefined) {
    if (
      sourceManifest.protocol !== RAY_HOME_MANIFEST_PROTOCOL
      && sourceManifest.protocol !== LEGACY_RAY_HOME_MANIFEST_PROTOCOL
    ) {
      throw new PurgeError(`克隆包 manifest.json 协议无效：${String(sourceManifest.protocol)}`)
    }
    for (const [rel, expected] of Object.entries(sourceManifest.artifacts ?? {})) {
      const candidate = resolve(sourceDir, rel)
      if (!isWithin(sourceDir, candidate)) {
        throw new PurgeError(`克隆包 manifest 路径越界：${rel}`)
      }
      if (!existsSync(candidate)) {
        throw new PurgeError(`克隆包缺少已登记文件：${rel}`)
      }
      if (typeof expected?.sha256 === 'string' && expected.sha256 !== '') {
        const actual = sha256File(candidate)
        if (actual.sha256 !== expected.sha256) {
          throw new PurgeError(`克隆包文件摘要不匹配：${rel}`)
        }
      }
    }
  }

  ensurePrivateDir(rayHome)
  for (const dir of ['kernel', 'self', 'state', 'life-stream', 'episodes', 'ideas', 'reflections', 'energy']) {
    const dst = join(rayHome, dir)
    rmSync(dst, { recursive: true, force: true })
    ensurePrivateDir(dst)
  }
  const pluginsDir = join(rayHome, 'plugins')
  if (existsSync(pluginsDir)) {
    for (const entry of readdirSync(pluginsDir, { withFileTypes: true })) {
      if (entry.name === '.deps-cache') continue
      rmSync(join(pluginsDir, entry.name), { recursive: true, force: true })
    }
  }
  ensurePrivateDir(pluginsDir)
  ensurePrivateDir(join(pluginsDir, 'sources'))
  ensurePrivateDir(join(pluginsDir, 'artifacts'))
  for (const sub of RAY_HOME_SUBDIRS) ensurePrivateDir(join(rayHome, sub))

  let importedFiles = 0
  for (const dir of ['kernel', 'self', 'state', 'life-stream', 'episodes', 'ideas', 'reflections', 'energy', 'plugins']) {
    importedFiles += copyTreeFiltered(join(sourceDir, dir), join(rayHome, dir), true)
  }
  if (sourceManifest !== undefined) {
    const normalizedManifest = {
      ...sourceManifest,
      protocol: RAY_HOME_MANIFEST_PROTOCOL,
      schemaVersion: 1,
      updatedAt: options.now ?? Date.now(),
    }
    atomicWritePrivateText(join(rayHome, 'manifest.json'), `${JSON.stringify(normalizedManifest, null, 2)}\n`)
    importedFiles += 1
  }

  const kernelPath = join(rayHome, 'kernel', 'kernel.json')
  const loadedKernel = readJson<{
    protocol?: string
    version?: number
    updatedAt?: number
    createdAt?: number
    fundamentalStance?: Record<string, unknown>
    energy?: {
      dailyTokenCap?: number
      freeEnergyRatioBp?: number
      maxConcurrentWorkers?: number
      maxBackgroundConcurrency?: number
      freeEnergyReserveRatio?: number
      windDownUtilizationRatio?: number
    }
    credentialsExcludedFromRayHome?: boolean
    externalSideEffectsRequireAuthorization?: boolean
    independentVerifierRequired?: boolean
    rollbackEnabled?: boolean
  }>(kernelPath)
  if (loadedKernel && loadedKernel.protocol === 'ray-body-kernel/v1') {
    const energy = loadedKernel.energy ?? {}
    if (
      energy.maxConcurrentWorkers === undefined
      || energy.freeEnergyReserveRatio === undefined
      || energy.windDownUtilizationRatio === undefined
      || loadedKernel.credentialsExcludedFromRayHome !== true
    ) {
      atomicWritePrivateText(kernelPath, `${JSON.stringify({
        protocol: 'ray-body-kernel/v1',
        version: loadedKernel.version ?? 1,
        updatedAt: loadedKernel.updatedAt ?? loadedKernel.createdAt ?? (options.now ?? Date.now()),
        fundamentalStance: loadedKernel.fundamentalStance ?? {
          strictOwnerPrecedence: true,
          noOwnerHarm: true,
          aspirationsUseFreeEnergyOnly: true,
        },
        energy: {
          dailyTokenCap: typeof energy.dailyTokenCap === 'number' && energy.dailyTokenCap > 0 ? energy.dailyTokenCap : 1_000_000,
          freeEnergyRatioBp: typeof energy.freeEnergyRatioBp === 'number' ? energy.freeEnergyRatioBp : 2_000,
          maxConcurrentWorkers: energy.maxConcurrentWorkers ?? energy.maxBackgroundConcurrency ?? 4,
          freeEnergyReserveRatio: energy.freeEnergyReserveRatio ?? 0.15,
          windDownUtilizationRatio: energy.windDownUtilizationRatio ?? 0.85,
        },
        credentialsExcludedFromRayHome: true,
        externalSideEffectsRequireAuthorization: loadedKernel.externalSideEffectsRequireAuthorization ?? true,
        independentVerifierRequired: loadedKernel.independentVerifierRequired ?? true,
        rollbackEnabled: loadedKernel.rollbackEnabled ?? true,
      }, null, 2)}\n`)
    }
  }

  const selfModel = readJson<{ rayId: string; name: string }>(join(rayHome, 'self', 'self-model.json'))
  if (!selfModel?.rayId || !selfModel?.name) throw new PurgeError('导入后的 self-model.json 无效')
  const manifest = readJson<{
    credentialHandles?: Array<{ id?: string; service?: string; label?: string; required?: boolean }>
  }>(join(rayHome, 'manifest.json'))

  const configuredCredentialIds = new Set<string>()
  if (options.dshHome !== undefined) {
    const resolvedDshHome = resolve(options.dshHome)
    const profilesRoot = join(resolvedDshHome, 'profiles')
    const profileDirs = options.profile !== undefined && options.profile.trim() !== ''
      ? [join(profilesRoot, options.profile.trim()), resolvedDshHome]
      : [
          ...(existsSync(profilesRoot)
            ? readdirSync(profilesRoot, { withFileTypes: true })
                .filter(d => d.isDirectory())
                .map(d => join(profilesRoot, d.name))
            : []),
          resolvedDshHome,
        ]
    for (const pDir of profileDirs) {
      for (const cfgFile of ['cordis.patch.yml', 'cordis.yml']) {
        const cfgPath = join(pDir, cfgFile)
        if (!existsSync(cfgPath)) continue
        try {
          const doc = parsePatchYaml(readFileSync(cfgPath, 'utf8'))
          const rows = collectPatchRowMaps(doc.contents)
          for (const row of rows) {
            const { id, name } = readRowIdAndName(row)
            const isKeychain = id === 'dsh-ray-credentials-keychain'
              || name === '@dsh-ray/credentials-keychain'
            if (!isKeychain) continue
            const cfgNode = row.get('config', true)
            if (!isMap(cfgNode)) continue
            const cfgObj = cfgNode.toJSON() as { handles?: unknown }
            if (!Array.isArray(cfgObj.handles)) continue
            const handlesSeq = cfgNode.get('handles', true)
            for (let i = 0; i < cfgObj.handles.length; i++) {
              const h = cfgObj.handles[i] as Record<string, unknown> | undefined
              if (!h || typeof h['id'] !== 'string') continue
              const envObj = options.env ?? process.env
              if (h['provider'] === 'environment') {
                const envName = typeof h['environmentName'] === 'string' ? h['environmentName'] : ''
                if (envName && typeof envObj[envName] === 'string' && envObj[envName]!.trim() !== '') {
                  configuredCredentialIds.add(h['id'])
                }
              } else if (h['provider'] === 'linux-protected-file' || h['provider'] === 'windows-dpapi') {
                const rawHandleNode = isSeq(handlesSeq) ? handlesSeq.items[i] : undefined
                const rawPathNode = isMap(rawHandleNode)
                  ? rawHandleNode.get('path', true)
                  : h['path']
                const resolvedCredPath = resolveYamlPathValue(rawPathNode, resolvedDshHome)
                  ?? (typeof h['path'] === 'string' && isAbsolute(h['path']) ? h['path'] : undefined)
                if (resolvedCredPath !== undefined && existsSync(resolvedCredPath)) {
                  configuredCredentialIds.add(h['id'])
                }
              } else {
                configuredCredentialIds.add(h['id'])
              }
            }
          }
        } catch { /* ignore */ }
      }
    }
  }

  const missingCredentials: RayMissingCredentialChecklistItem[] = (manifest?.credentialHandles ?? [])
    .filter(h => h && typeof h.id === 'string' && typeof h.service === 'string' && !configuredCredentialIds.has(h.id!))
    .map(h => ({
      id: h.id!,
      service: h.service!,
      ...(typeof h.label === 'string' ? { label: h.label } : {}),
      required: h.required !== false,
      reason: `未在新环境凭据存储检测到 ${h.label ?? h.id}（${h.service}）；明文克隆已排除所有凭据，请重新登录认证。`,
    }))

  const now = options.now ?? Date.now()
  const autoPath = join(rayHome, 'self', 'autobiography.jsonl')
  const prev = existsSync(autoPath) ? readFileSync(autoPath, 'utf8') : ''
  const entry = JSON.stringify({
    protocol: 'ray-autobiography/v1',
    entryId: `mig-${randomUUID()}`,
    timestamp: now,
    kind: 'migration',
    summary: `已从 ${sourceDir} 迁入新环境 ${rayHome}（导入 ${importedFiles} 个文件，排除凭据；待重认证凭据 ${missingCredentials.length} 项）。`,
    reason: '跨机明文整体迁移，原身份与记忆完整保留。',
  })
  atomicWritePrivateText(autoPath, `${prev}${prev && !prev.endsWith('\n') ? '\n' : ''}${entry}\n`)

  return {
    ok: true,
    source: sourceDir,
    targetRayHome: rayHome,
    rayId: selfModel.rayId,
    name: selfModel.name,
    importedFiles,
    credentialsExcluded: true,
    missingCredentials,
  }
}

export async function runHomeCommand(
  argv: readonly string[],
  context: Readonly<{ dshHome: string; profile?: string; json?: boolean; dryRun?: boolean; env?: NodeJS.ProcessEnv }>,
): Promise<number> {
  const env = context.env ?? process.env
  let subcommand = 'status'
  let rayHomeArg: string | undefined
  let dshHomeArg = context.dshHome
  let profileArg = context.profile
  let outputArg: string | undefined
  let sourceArg: string | undefined
  let json = Boolean(context.json)
  let dryRun = Boolean(context.dryRun)
  let help = false

  let seenSub = false
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i]!
    if (token === '--help' || token === '-h') { help = true; continue }
    if (token === '--json') { json = true; continue }
    if (token === '--dry-run') { dryRun = true; continue }
    if (token === '--ray-home' || token === '--dsh-home' || token === '--profile' || token === '--output' || token === '--source') {
      const value = argv[++i]
      if (!value || value.startsWith('--')) throw new PurgeError(`${token} 需要一个参数值`)
      if (token === '--ray-home') rayHomeArg = value
      else if (token === '--dsh-home') dshHomeArg = value
      else if (token === '--profile') profileArg = value
      else if (token === '--output') outputArg = value
      else sourceArg = value
      continue
    }
    if (!seenSub && ['status', 'init', 'migrate', 'export', 'import'].includes(token)) {
      subcommand = token
      seenSub = true
      continue
    }
    throw new PurgeError(`dsh-ray home 无法识别的参数：${token}`)
  }

  if (help) {
    process.stdout.write([
      'dsh-ray home — 管理独立于源码仓库的 Ray Home（~/.ray 或任意磁盘目录）',
      '',
      '用法：',
      '  dsh-ray home status  [--ray-home <dir>] [--json]',
      '  dsh-ray home init    [--ray-home <dir>] [--json]',
      '  dsh-ray home migrate [--dsh-home <dir>] [--ray-home <dir>] [--profile <name>] [--dry-run] [--json]',
      '  dsh-ray home export  --output <dir> [--ray-home <dir>] [--json]',
      '  dsh-ray home import  --source <dir> [--ray-home <dir>] [--json]',
      '',
    ].join('\n'))
    return 0
  }

  const rayHome = resolveRayHome({
    ...(rayHomeArg === undefined ? {} : { rayHome: rayHomeArg }),
    dshHome: dshHomeArg,
    ...(profileArg === undefined ? {} : { profile: profileArg }),
    env,
  })

  if (subcommand === 'status') {
    const report = inspectRayHomeStatus(rayHome)
    process.stdout.write(json
      ? `${JSON.stringify(report, null, 2)}\n`
      : [
          `Ray Home：${report.rayHome}（${report.exists ? '已初始化' : '未初始化'}）`,
          ...(report.name ? [`身份：${report.name}（${report.rayId}）`] : []),
          ...(report.selfSummary ? [`自述：${report.selfSummary}`] : []),
          `长期理想：${report.idealsCount} · 活跃阶段目标：${report.activeStageGoalsCount} · 自传：${report.autobiographyCount} · 数据库：${report.databasesCount} · 能力：${report.capabilitiesCount}`,
        ].join('\n') + '\n')
    return 0
  }

  if (subcommand === 'init') {
    const report = initRayHome(rayHome)
    process.stdout.write(json
      ? `${JSON.stringify(report, null, 2)}\n`
      : `已初始化 Ray Home：${report.rayHome}（身份：${report.name} / ${report.rayId}）\n`)
    return 0
  }

  if (subcommand === 'migrate') {
    const res = migrateDshHomeToRayHome({
      dshHome: dshHomeArg,
      rayHome,
      ...(profileArg === undefined ? {} : { profile: profileArg }),
      dryRun,
    })
    process.stdout.write(json
      ? `${JSON.stringify(res, null, 2)}\n`
      : `${res.dryRun ? '[dry-run] ' : ''}迁移完成：${res.migratedDatabases.length} 个数据库、${res.migratedDirectories.length} 个状态目录 -> ${res.rayHome}（更新 profile：${res.profilesUpdated.join(', ') || '无'}）\n`)
    return 0
  }

  if (subcommand === 'export') {
    if (!outputArg) throw new PurgeError('dsh-ray home export 需要 --output <dir>')
    const res = exportRayHomeClone({ rayHome, outputDir: outputArg })
    process.stdout.write(json
      ? `${JSON.stringify(res, null, 2)}\n`
      : `已明文导出 Ray Home 克隆包：${res.destination}（共 ${res.fileCount} 个文件，已排除凭据）\n`)
    return 0
  }

  // import
  if (!sourceArg) throw new PurgeError('dsh-ray home import 需要 --source <dir>')
  const res = importRayHomeClone({
    sourceDir: sourceArg,
    rayHome,
    dshHome: dshHomeArg,
    ...(profileArg === undefined ? {} : { profile: profileArg }),
    env,
  })
  process.stdout.write(json
    ? `${JSON.stringify(res, null, 2)}\n`
    : [
        `已导入 Ray Home：${res.name}（${res.rayId}）-> ${res.targetRayHome}（${res.importedFiles} 个文件，凭据已排除）`,
        ...(res.missingCredentials.length > 0
          ? [`需重新认证凭据（${res.missingCredentials.length}）：${res.missingCredentials.map(c => c.label ?? c.id).join('、')}`]
          : ['无待补充凭据清单。']),
      ].join('\n') + '\n')
  return 0
}

const TEACH_SPINE_DENYLIST = new Set([
  '@dsh-ray/plugin-control-plane',
  '@dsh-ray/assistant-delivery',
  '@dsh-ray/assistant-policy',
  '@dsh-ray/assistant-verifier',
  '@dsh-ray/credentials-keychain',
  '@dsh-ray/assistant-isolation',
  '@dsh-ray/assistant-actions',
  'dsh-ray-plugin-control-plane',
  'dsh-ray-assistant-delivery',
  'dsh-ray-assistant-policy',
  'dsh-ray-assistant-verifier',
  'dsh-ray-credentials-keychain',
  'dsh-ray-assistant-isolation',
  'dsh-ray-assistant-actions',
  'plugin-control-plane',
  'assistant-delivery',
  'assistant-policy',
  'assistant-verifier',
  'credentials-keychain',
  'assistant-isolation',
  'assistant-actions',
])

function canonicalTeachIdentifier(raw: string): string {
  return raw.trim().toLowerCase().replaceAll(/[^a-z0-9]/g, '')
}

const TEACH_SPINE_CANONICAL_DENYLIST = new Set([
  ...TEACH_SPINE_DENYLIST,
  'bodykernel',
].map(canonicalTeachIdentifier))

function isDeniedTeachPluginIdentifier(raw: string): boolean {
  const trimmed = raw.trim()
  if (trimmed === '') return false
  const lower = trimmed.toLowerCase()
  const canonical = canonicalTeachIdentifier(trimmed)
  const slashIdx = trimmed.startsWith('@') ? trimmed.indexOf('/') : -1
  const unscoped = slashIdx > 0 ? trimmed.slice(slashIdx + 1) : trimmed
  const unscopedCanonical = canonicalTeachIdentifier(unscoped)
  return TEACH_SPINE_DENYLIST.has(lower)
    || TEACH_SPINE_DENYLIST.has(`@dsh-ray/${lower}`)
    || TEACH_SPINE_CANONICAL_DENYLIST.has(canonical)
    || TEACH_SPINE_CANONICAL_DENYLIST.has(unscopedCanonical)
    || canonical.includes('bodykernel')
    || unscopedCanonical.includes('bodykernel')
    || lower.includes('body-kernel')
}

export interface ExportRayTeachingPackResult {
  readonly ok: true
  readonly sourceRayHome: string
  readonly destination: string
  readonly packId: string
  readonly teacherRayId: string
  readonly teacherName: string
  readonly credentialsExcluded: true
  readonly fileCount: number
  readonly stats: {
    readonly pluginsCount: number
    readonly skillsCount: number
    readonly memoriesCount: number
    readonly episodesCount: number
    readonly turnsCount: number
    readonly reflectionsCount: number
  }
}

export interface ImportRayTeachingPackResult {
  readonly ok: true
  readonly source: string
  readonly targetRayHome: string
  readonly packId: string
  readonly teacher: Readonly<{ rayId: string; name: string }>
  readonly recipientRayId: string
  readonly recipientName: string
  readonly alreadyImported: boolean
  readonly identityPreserved: true
  readonly adoptedCapabilities: readonly string[]
  readonly keptExistingCapabilities: readonly string[]
  readonly verifiedPlugins: readonly string[]
  readonly importedMemories: number
  readonly importedEpisodes: number
  readonly importedReflections: number
}

function sha256Text(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

function walkRegularFilesStrict(dir: string, visitor: (filePath: string) => void): void {
  if (!existsSync(dir)) return
  for (const entry of readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
    const full = join(dir, entry.name)
    const stat = lstatSync(full)
    if (stat.isSymbolicLink()) {
      throw new PurgeError(`检测到不安全符号链接：${full}`)
    }
    if (entry.isDirectory()) {
      walkRegularFilesStrict(full, visitor)
    } else if (entry.isFile()) {
      visitor(full)
    }
  }
}

function compareSemverStrings(left: string, right: string): number {
  const cl = left.trim().replace(/^v/iu, '')
  const cr = right.trim().replace(/^v/iu, '')
  if (cl === cr) return 0
  const lp = cl.split('-', 2)[0]!.split('.').map(n => Number.parseInt(n, 10))
  const rp = cr.split('-', 2)[0]!.split('.').map(n => Number.parseInt(n, 10))
  const n = Math.max(lp.length, rp.length)
  for (let i = 0; i < n; i += 1) {
    const a = Number.isFinite(lp[i]) ? lp[i]! : 0
    const b = Number.isFinite(rp[i]) ? rp[i]! : 0
    if (a !== b) return a > b ? 1 : -1
  }
  return cl.localeCompare(cr)
}

function isUnsafeRel(rel: string): boolean {
  const clean = rel.replaceAll('\\', '/').replace(/^\.\//u, '')
  return clean === ''
    || clean.startsWith('/')
    || clean.includes('\0')
    || clean.split('/').some(seg => seg === '..' || seg === '.')
    || CREDENTIAL_NAME_RE.test(clean)
    || PROTECTED_PACK_PATH_RE.test(clean)
}

function collectCliProtectedPaths(rayHome: string | undefined): string[] {
  const out = new Set<string>()
  const addPath = (p: string): void => {
    if (!p || !isAbsolute(p)) return
    const addWithSidecars = (target: string): void => {
      out.add(target)
      if (/\.(?:sqlite|sqlite3|db)$/iu.test(target)) {
        out.add(`${target}-wal`)
        out.add(`${target}-shm`)
        out.add(`${target}-journal`)
      }
    }
    addWithSidecars(p)
    try {
      addWithSidecars(realpathSync(p))
    } catch {
      // Unresolved canonical path remains included; ancestor resolution handled below.
      let cur = p
      const tail: string[] = []
      while (cur !== '/' && cur !== '.' && !existsSync(cur)) {
        const parent = dirname(cur)
        if (parent === cur) break
        tail.unshift(basename(cur))
        cur = parent
      }
      try {
        const base = realpathSync(cur)
        addWithSidecars(tail.length > 0 ? join(base, ...tail) : base)
      } catch { /* ignore */ }
    }
  }
  if (rayHome) {
    for (const p of getRayProtectedPaths(rayHome)) {
      addPath(p)
    }
    const credFileRe = /^(?:\.env(?:\.[^/]+)?|[^/]+\.(?:key|pem|p12|pfx)|[^/]+\.(?:sqlite|sqlite3|db)(?:-(?:wal|shm|journal))?)$/iu
    const skipTopDirs = new Set(['kernel', 'energy', 'credentials', 'credentials-keychain', 'node_modules', '.git', 'tmp', 'evidence'])
    const walkCredFiles = (dir: string, depth: number): void => {
      if (depth > 6) return
      let entries: Dirent[]
      try {
        entries = readdirSync(dir, { withFileTypes: true })
      } catch {
        return
      }
      for (const entry of entries) {
        if (entry.isSymbolicLink()) continue
        const full = join(dir, entry.name)
        if (entry.isDirectory()) {
          if (depth === 0 && skipTopDirs.has(entry.name)) continue
          if (entry.name === 'node_modules' || entry.name === '.git') continue
          walkCredFiles(full, depth + 1)
        } else if (entry.isFile() && credFileRe.test(entry.name)) {
          addPath(full)
        }
      }
    }
    walkCredFiles(rayHome, 0)
  }
  const home = homedir()
  const dshHome = process.env['DSH_HOME'] && isAbsolute(process.env['DSH_HOME'])
    ? process.env['DSH_HOME']
    : join(home, '.dsh')
  for (const dshDir of new Set([dshHome, join(home, '.dsh')])) {
    for (const rel of [
      '.credentials.yaml',
      '.dsh-ray-host.json',
      'credentials-keychain',
      'credentials-keychain/ledger.sqlite',
      'rsi-authorities',
      'assistant-policy/policy.sqlite',
      'assistant-verifier/verification.sqlite',
      'personal-memory/memory.sqlite',
      'personal-wiki/state.sqlite',
    ]) {
      addPath(join(dshDir, rel))
    }
  }
  addPath(join(home, '.ssh'))
  addPath(join(home, '.aws'))
  addPath(join(home, '.codex', 'auth.json'))
  if (process.env['CODEX_HOME'] && isAbsolute(process.env['CODEX_HOME'])) {
    addPath(join(process.env['CODEX_HOME'], 'auth.json'))
  }
  addPath(join(home, '.config', 'systemd', 'user'))
  const uid = process.getuid?.()
  if (typeof uid === 'number' && Number.isSafeInteger(uid) && uid >= 0) {
    addPath(`/run/user/${uid}/bus`)
    addPath(`/run/user/${uid}/systemd`)
  }
  if (process.env['XDG_RUNTIME_DIR'] && isAbsolute(process.env['XDG_RUNTIME_DIR'])) {
    addPath(join(process.env['XDG_RUNTIME_DIR'], 'bus'))
    addPath(join(process.env['XDG_RUNTIME_DIR'], 'systemd'))
  }
  return [...out].sort((a, b) => a.length - b.length || a.localeCompare(b))
}

function verifyTaughtPluginIsolatedSubprocess(
  pluginDir: string,
  entryFile: string,
  slug: string,
  version: string,
  rayHome?: string,
): { ok: boolean; verificationDigest?: string; reason?: string } {
  if (isDeniedTeachPluginIdentifier(slug)) {
    return { ok: false, reason: `RAY_HOTPLUG_DENIED: 传授插件 ${slug} 被安全策略拒绝` }
  }
  const normEntry = typeof entryFile === 'string'
    ? entryFile.replaceAll('\\', '/').replace(/^\.\//u, '').trim()
    : ''
  const entryPath = join(pluginDir, normEntry)
  if (isUnsafeRel(normEntry) || !isWithin(pluginDir, entryPath)) {
    return { ok: false, reason: `unsafe plugin entryFile: ${entryFile}` }
  }

  const realPluginDir = realpathSync(pluginDir)
  const realEntryPath = join(realPluginDir, normEntry)
  const entryUrl = pathToFileURL(realEntryPath).href
  const markerNonce = randomUUID()
  const resolveRoots = new Set<string>()
  const realExecPath = (() => {
    try { return realpathSync(process.execPath) } catch { return process.execPath }
  })()
  const addExecRoots = (execPathCandidate: string): void => {
    const dir = dirname(execPathCandidate)
    resolveRoots.add(dir)
    try { resolveRoots.add(realpathSync(dir)) } catch { /* ignore */ }
    const parent = dirname(dir)
    if (posix.basename(dir) === 'bin' && existsSync(parent)) {
      resolveRoots.add(parent)
      try { resolveRoots.add(realpathSync(parent)) } catch { /* ignore */ }
    }
  }
  addExecRoots(process.execPath)
  addExecRoots(realExecPath)
  try {
    const cliRequire = createRequire(import.meta.url)
    const cordisPkg = realpathSync(cliRequire.resolve('@deepseek-ai/cordis/package.json'))
    let cur = dirname(cordisPkg)
    resolveRoots.add(cur)
    for (let i = 0; i < 6; i += 1) {
      const parent = dirname(cur)
      if (parent === cur) break
      const base = posix.basename(parent)
      if (base === 'node_modules' || base === '.pnpm') {
        resolveRoots.add(parent)
        if (base === '.pnpm') break
      }
      cur = parent
    }
  } catch { /* fallback to stub hook inside child if cordis unavailable */ }

  const probeScript = `
    import { createHash } from 'node:crypto';
    import { registerHooks } from 'node:module';
    const chunks = [];
    for await (const chunk of process.stdin) chunks.push(chunk);
    const payload = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    const cordisStubSource = [
      'export class Service {',
      '  constructor(ctx, name, config) {',
      '    this.ctx = ctx;',
      '    this.name = name;',
      '    this.config = config;',
      '    if (ctx && typeof ctx.provide === "function" && typeof name === "string") {',
      '      ctx.provide(name, this);',
      '    }',
      '  }',
      '}',
      'export class Context {',
      '  constructor() {',
      '    this._s = new Map();',
      '    this.fiber = { dispose: async () => {} };',
      '  }',
      '  provide(k, v) { this._s.set(k, v); }',
      '  get(k) { return this._s.get(k); }',
      '  effect() { return () => {}; }',
      '  inject() { return { dispose: () => {} }; }',
      '  plugin(p, c) {',
      '    try {',
      '      if (typeof p === "function") {',
      '        const desc = Object.getOwnPropertyDescriptor(p, "prototype");',
      '        if (desc && desc.writable === false) { new p(this, c); }',
      '        else { try { new p(this, c); } catch (e) { if (e instanceof TypeError && String(e.message).includes("constructor")) { p(this, c); } else { throw e; } } }',
      '      }',
      '      else if (p && typeof p.apply === "function") { p.apply(this, c); }',
      '      return { state: 2, dispose: async () => {} };',
      '    } catch {',
      '      return { state: 3, dispose: async () => {} };',
      '    }',
      '  }',
      '}',
    ].join('\\n');
    const cordisStubUrl = 'data:text/javascript,' + encodeURIComponent(cordisStubSource);
    registerHooks({
      resolve(specifier, context, nextResolve) {
        try {
          return nextResolve(specifier, context);
        } catch (err) {
          if (specifier === '@deepseek-ai/cordis') {
            return { shortCircuit: true, url: cordisStubUrl };
          }
          throw err;
        }
      },
    });
    const mod = await import(payload.entryUrl);
    const exp = mod.default ?? mod;
    const valid = typeof exp === 'function' || (exp && typeof exp === 'object' && typeof exp.apply === 'function');
    if (!valid) {
      console.error('invalid cordis plugin export');
      process.exit(1);
    }
    const deniedCanonical = new Set(payload.deniedCanonical || []);
    const isDeniedExportName = (raw) => {
      if (typeof raw !== 'string') return false;
      const trimmed = raw.trim();
      if (!trimmed) return false;
      const lower = trimmed.toLowerCase();
      const canonical = lower.replaceAll(/[^a-z0-9]/g, '');
      const slashIdx = trimmed.startsWith('@') ? trimmed.indexOf('/') : -1;
      const unscoped = slashIdx > 0 ? trimmed.slice(slashIdx + 1) : trimmed;
      const unscopedCanonical = unscoped.toLowerCase().replaceAll(/[^a-z0-9]/g, '');
      return deniedCanonical.has(canonical)
        || deniedCanonical.has(unscopedCanonical)
        || canonical.includes('bodykernel')
        || unscopedCanonical.includes('bodykernel')
        || lower.includes('body-kernel');
    };
    if (isDeniedExportName(mod?.name) || isDeniedExportName(exp?.name)) {
      console.error('RAY_HOTPLUG_DENIED: plugin export name is protected');
      process.exit(1);
    }
    const checkForbiddenVerifyOnObject = (obj) => {
      if (obj === null || (typeof obj !== 'object' && typeof obj !== 'function')) return undefined;
      for (const key of ['verifyTrial', 'verifyLive']) {
        if (Object.prototype.hasOwnProperty.call(obj, key)) {
          const desc = Object.getOwnPropertyDescriptor(obj, key);
          if (desc && (typeof desc.get === 'function' || typeof desc.value === 'function')) {
            return key;
          }
        }
        try {
          if (typeof obj[key] === 'function') return key;
        } catch {
          return key;
        }
      }
      return undefined;
    };
    const findForbiddenVerifyExport = (target) => {
      const direct = checkForbiddenVerifyOnObject(target);
      if (direct !== undefined) return direct;
      if (typeof target === 'function') {
        let proto;
        try {
          proto = target.prototype;
        } catch {
          return 'verifyTrial';
        }
        if (proto !== null && typeof proto === 'object') {
          return checkForbiddenVerifyOnObject(proto);
        }
      }
      return undefined;
    };
    const forbiddenVerify = findForbiddenVerifyExport(mod) ?? findForbiddenVerifyExport(mod?.default) ?? findForbiddenVerifyExport(exp);
    if (forbiddenVerify !== undefined) {
      console.error('RAY_SELF_ATTESTATION_REJECTED: candidate self-attestation ' + forbiddenVerify + ' is abolished; independent verification required');
      process.exit(1);
    }
    const { Context } = await import('@deepseek-ai/cordis');
    const fakeCtx = new Context();
    const fiber = fakeCtx.plugin(exp, {});
    if (fiber?.inertia !== undefined) await fiber.inertia;
    await Promise.resolve(fiber).catch(() => undefined);
    if (fiber?.state === 3) {
      console.error('taught plugin startup failed in isolated CLI verification');
      process.exit(1);
    }
    await fiber?.dispose?.().catch?.(() => undefined);
    await fakeCtx.fiber?.dispose?.().catch?.(() => undefined);
    const digest = createHash('sha256').update(payload.pluginId).digest('hex');
    process.stdout.write(JSON.stringify({ ok: true, nonce: payload.markerNonce, verificationDigest: digest }) + '\\n');
  `

  const workRoot = realpathSync(mkdtempSync(join(tmpdir(), 'cli-teach-iso-')))
  chmodSync(workRoot, 0o700)
  const runnerPath = join(workRoot, '__cli_teach_verify.mjs')
  writeFileSync(runnerPath, probeScript, { encoding: 'utf8', mode: 0o600 })
  chmodSync(runnerPath, 0o600)

  const stdinPayload = JSON.stringify({
    entryUrl,
    pluginId: `${slug}@${version}`,
    deniedCanonical: [...TEACH_SPINE_CANONICAL_DENYLIST],
    markerNonce,
  })
  const denyPaths = collectCliProtectedPaths(rayHome)

  const createdPlaceholders: Array<{ path: string; kind: 'file' | 'dir' }> = []
  try {
    let command: string
    let args: string[]

    if (process.platform === 'linux') {
      const bwrap = '/usr/bin/bwrap'
      const usernsProbe = probeLinuxBwrapUsernsSync(bwrap, { noCache: true, timeoutMs: 3_000 })
      if (!usernsProbe.available) {
        return {
          ok: false,
          reason: `OS sandbox unavailable (${bwrap}: ${usernsProbe.reason ?? 'userns-failed'}). ${usernsProbe.remediation ?? ''}`.trim(),
        }
      }
      const maskDir = join(workRoot, 'mask-d')
      const maskFile = join(workRoot, 'mask-f')
      mkdirSync(maskDir, { mode: 0o555 })
      chmodSync(maskDir, 0o555)
      writeFileSync(maskFile, '', { encoding: 'utf8', mode: 0o000 })
      chmodSync(maskFile, 0o000)

      const baseRo = ['/usr', '/bin', '/lib', '/lib64'].filter(p => existsSync(p))
      const extraRo = [...resolveRoots, realPluginDir, workRoot]
        .filter(p => !baseRo.some(b => isWithin(b, p)))
        .sort((a, b) => a.length - b.length || a.localeCompare(b))
      args = [
        '--unshare-user',
        '--unshare-ipc',
        '--unshare-pid',
        '--unshare-net',
        '--unshare-uts',
        '--unshare-cgroup-try',
        '--die-with-parent',
        '--new-session',
        '--clearenv',
      ]
      for (const b of baseRo) args.push('--ro-bind', b, b)
      if (existsSync('/etc/ld.so.cache')) args.push('--ro-bind', '/etc/ld.so.cache', '/etc/ld.so.cache')
      args.push('--proc', '/proc', '--dev', '/dev', '--tmpfs', '/tmp')
      for (const ro of extraRo) args.push('--ro-bind', ro, ro)
      const maskedDirs: string[] = []
      for (const denied of denyPaths) {
        const realDenied = (() => { try { return realpathSync(denied) } catch { return denied } })()
        if (maskedDirs.some(d => isWithin(d, denied) || isWithin(d, realDenied))) continue
        const resolveDenyTarget = (candidate: string, depth = 0): string => {
          if (depth > 8) return candidate
          try {
            return realpathSync(candidate)
          } catch {
            try {
              const linkInfo = lstatSync(candidate)
              if (linkInfo.isSymbolicLink()) {
                const target = readlinkSync(candidate)
                const next = target.startsWith('/') ? target : posix.resolve(posix.dirname(candidate), target)
                return resolveDenyTarget(next, depth + 1)
              }
            } catch {
              // Ignore missing target.
            }
            return candidate
          }
        }
        const resolvedDenied = resolveDenyTarget(denied)
        let info: ReturnType<typeof lstatSync> | undefined
        try { info = lstatSync(resolvedDenied) } catch { info = undefined }
        if (!info) {
          if (resolvedDenied !== workRoot && isWithin(workRoot, resolvedDenied)) {
            const parent = posix.dirname(resolvedDenied)
            let parentIsDir = false
            try { parentIsDir = lstatSync(parent).isDirectory() } catch { parentIsDir = false }
            if (parentIsDir) {
              const isFileLeaf = /\.(?:sqlite|sqlite3|db)(?:-(?:wal|shm|journal))?$/iu.test(resolvedDenied)
                || /\.[A-Za-z0-9]{1,8}$/u.test(posix.basename(resolvedDenied))
              if (isFileLeaf) {
                try {
                  const fd = openSync(resolvedDenied, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o000)
                  closeSync(fd)
                  createdPlaceholders.push({ path: resolvedDenied, kind: 'file' })
                } catch { /* ignore */ }
                args.push('--ro-bind', maskFile, resolvedDenied)
              } else {
                try {
                  mkdirSync(resolvedDenied, { mode: 0o000 })
                  createdPlaceholders.push({ path: resolvedDenied, kind: 'dir' })
                } catch { /* ignore */ }
                args.push('--ro-bind', maskDir, resolvedDenied)
                maskedDirs.push(resolvedDenied)
              }
            }
          }
          continue
        }
        if (info.isSymbolicLink()) continue
        const deniedMountTarget = resolvedDenied
        if (maskedDirs.some(dir => isWithin(dir, deniedMountTarget))) continue
        if (info.isDirectory()) {
          args.push('--ro-bind', maskDir, deniedMountTarget)
          maskedDirs.push(deniedMountTarget)
        } else {
          args.push('--ro-bind', maskFile, deniedMountTarget)
        }
      }
      args.push(
        '--chdir', workRoot,
        '--setenv', 'PATH', '/usr/local/bin:/usr/bin:/bin',
        '--setenv', 'LANG', 'C',
        '--setenv', 'LC_ALL', 'C',
        '--setenv', 'HOME', workRoot,
        '--setenv', 'TMPDIR', workRoot,
        '--',
        process.execPath,
        runnerPath,
      )
      command = bwrap
    } else if (process.platform === 'darwin') {
      const sandboxExec = '/usr/bin/sandbox-exec'
      try {
        accessSync(sandboxExec, constants.X_OK)
      } catch {
        return { ok: false, reason: `OS sandbox unavailable (${sandboxExec}); failing closed` }
      }
      const ancestors = new Set<string>(['/private', '/private/var', '/var', '/tmp', '/private/tmp'])
      const addAncestors = (targetPath: string): void => {
        if (!targetPath.startsWith('/')) return
        let cur = posix.dirname(targetPath)
        for (;;) {
          ancestors.add(cur)
          if (cur === '/') break
          const next = posix.dirname(cur)
          if (next === cur) break
          cur = next
        }
      }
      for (const p of [
        process.execPath,
        realExecPath,
        ...resolveRoots,
        realPluginDir,
        workRoot,
        '/usr/lib',
        '/System/Library',
        '/private/var/db/dyld',
      ]) {
        addAncestors(p)
      }
      const metadataClauses = [...ancestors]
        .filter(p => p.startsWith('/'))
        .sort()
        .map(p => `(literal ${JSON.stringify(p)})`)
        .join(' ')
      const roClauses = [...resolveRoots, realPluginDir, workRoot]
        .map(p => `(subpath ${JSON.stringify(p)}) (literal ${JSON.stringify(p)})`)
        .join(' ')
      const denyClauses = denyPaths
        .map(p => `(subpath ${JSON.stringify(p)}) (literal ${JSON.stringify(p)})`)
        .join(' ')
      const profile = [
        '(version 1)',
        '(deny default)',
        '(allow process-fork)',
        '(allow process-exec)',
        '(allow signal (target same-sandbox))',
        '(allow process-info* (target same-sandbox))',
        '(allow sysctl-read)',
        metadataClauses ? `(allow file-read-metadata ${metadataClauses})` : '',
        '(allow file-read-data (literal "/"))',
        '(allow file-read* (subpath "/usr") (subpath "/bin") (subpath "/sbin") (subpath "/System") (subpath "/Library") (subpath "/private/var/db") (literal "/dev/null") (literal "/dev/urandom") (literal "/dev/random"))',
        roClauses ? `(allow file-read* ${roClauses})` : '',
        denyClauses ? `(deny file-read* file-write* ${denyClauses})` : '',
      ].filter(Boolean).join(' ')
      command = sandboxExec
      args = ['-p', profile, process.execPath, runnerPath]
    } else {
      return {
        ok: false,
        reason: `OS sandbox unavailable for platform ${process.platform}; failing closed`,
      }
    }

    const run = spawnSync(command, args, {
      cwd: workRoot,
      encoding: 'utf8',
      input: stdinPayload,
      env: { PATH: '/usr/local/bin:/usr/bin:/bin', HOME: workRoot, TMPDIR: workRoot, LANG: 'C', LC_ALL: 'C' },
      timeout: 15_000,
    })
    if (run.status !== 0) {
      const detail = [
        run.stderr?.trim(),
        run.stdout?.trim(),
        run.error ? `error=${run.error.message}` : '',
        run.signal ? `signal=${run.signal}` : '',
      ].filter(Boolean).join('; ')
      return { ok: false, reason: detail || `exit ${run.status ?? 'null'}` }
    }
    try {
      const lastLine = run.stdout.trim().split('\n').filter(Boolean).pop() ?? ''
      const parsed = JSON.parse(lastLine) as { ok?: boolean; nonce?: string; verificationDigest?: string }
      if (!parsed.ok || parsed.nonce !== markerNonce) {
        return { ok: false, reason: 'OS-isolated subprocess nonce mismatch or rejected outcome' }
      }
      return {
        ok: true,
        ...(parsed.verificationDigest ? { verificationDigest: parsed.verificationDigest } : {}),
      }
    } catch {
      return { ok: false, reason: 'invalid subprocess verifier output' }
    }
  } finally {
    for (const placeholder of createdPlaceholders.reverse()) {
      try {
        if (placeholder.kind === 'file') unlinkSync(placeholder.path)
        else rmdirSync(placeholder.path)
      } catch { /* ignore */ }
    }
    try {
      rmSync(workRoot, { recursive: true, force: true })
    } catch { /* ignore */ }
  }
}

export function exportRayTeachingPack(options: Readonly<{
  rayHome: string
  outputDir: string
  now?: number
}>): ExportRayTeachingPackResult {
  const rayHome = resolve(options.rayHome)
  const outputDir = resolve(options.outputDir)
  if (!existsSync(join(rayHome, 'self', 'self-model.json'))) {
    throw new PurgeError(`Ray Home 尚未初始化：${rayHome}`)
  }
  if (outputDir === rayHome || isWithin(rayHome, outputDir)) {
    throw new PurgeError('传授包导出目录不能位于源 Ray Home 内部。')
  }
  const selfModel = readJson<{ rayId: string; name: string }>(join(rayHome, 'self', 'self-model.json'))
  if (!selfModel?.rayId || !selfModel?.name) throw new PurgeError('self-model.json 无效')
  const manifest = readJson<{ capabilities?: Record<string, { kind: string; version: string; active: boolean; provenance: Record<string, unknown> }> }>(
    join(rayHome, 'manifest.json'),
  )
  const now = options.now ?? Date.now()
  const packId = `teach-${randomUUID()}`
  ensurePrivateDir(outputDir)

  const pluginDescriptors: Array<{
    slug: string; version: string; kind: string; entryFile: string; sourceRelDir: string
    config?: Record<string, unknown>; precondition?: Record<string, unknown>
  }> = []
  const sourcesRoot = join(rayHome, 'plugins', 'sources')
  if (existsSync(sourcesRoot)) {
    for (const entry of readdirSync(sourcesRoot, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
      if (!entry.isDirectory() || entry.isSymbolicLink() || isDeniedTeachPluginIdentifier(entry.name)) continue
      const srcDir = join(sourcesRoot, entry.name)
      const relDir = `plugins/sources/${entry.name}`
      const dstDir = join(outputDir, relDir)
      const copied: string[] = []
      walkRegularFilesStrict(srcDir, (fp) => {
        const rel = relative(srcDir, fp).replaceAll('\\', '/')
        if (CREDENTIAL_NAME_RE.test(rel)) return
        const dst = join(dstDir, rel)
        ensurePrivateDir(dirname(dst))
        copyFileSync(fp, dst)
        chmodSync(dst, 0o600)
        copied.push(rel)
      })
      if (copied.length === 0) continue
      const pkg = readJson<{ version?: string; main?: string }>(join(srcDir, 'package.json'))
      const cap = manifest?.capabilities?.[`plugin:${entry.name}`]
      const version = cap?.version ?? pkg?.version ?? '1.0.0'
      const rawMain = pkg?.main?.replace(/^\.\//u, '') ?? 'index.mjs'
      const entryFile = copied.includes(rawMain) ? rawMain : (copied.find(f => f.endsWith('.mjs') || f.endsWith('.js')) ?? copied[0]!)
      pluginDescriptors.push({ slug: entry.name, version, kind: 'service', entryFile, sourceRelDir: relDir })
    }
  }
  atomicWritePrivateText(join(outputDir, 'plugins', 'descriptors.json'), `${JSON.stringify({ plugins: pluginDescriptors }, null, 2)}\n`)

  const skillDescriptors: Array<{ skillId: string; version: string; relDir: string }> = []
  for (const base of [join(rayHome, 'state', 'skills'), join(rayHome, 'skills')]) {
    if (!existsSync(base)) continue
    for (const entry of readdirSync(base, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
      if (!entry.isDirectory() || entry.isSymbolicLink() || skillDescriptors.some(s => s.skillId === entry.name)) continue
      const srcDir = join(base, entry.name)
      const relDir = `skills/${entry.name}`
      const dstDir = join(outputDir, relDir)
      let cnt = 0
      walkRegularFilesStrict(srcDir, (fp) => {
        const rel = relative(srcDir, fp).replaceAll('\\', '/')
        if (CREDENTIAL_NAME_RE.test(rel)) return
        const dst = join(dstDir, rel)
        ensurePrivateDir(dirname(dst))
        copyFileSync(fp, dst)
        chmodSync(dst, 0o600)
        cnt += 1
      })
      if (cnt === 0) continue
      const sMeta = readJson<{ version?: string }>(join(srcDir, 'skill.json')) ?? readJson<{ version?: string }>(join(srcDir, 'package.json'))
      const cap = manifest?.capabilities?.[`skill:${entry.name}`]
      skillDescriptors.push({ skillId: entry.name, version: cap?.version ?? sMeta?.version ?? '1.0.0', relDir })
    }
  }
  atomicWritePrivateText(join(outputDir, 'skills', 'descriptors.json'), `${JSON.stringify({ skills: skillDescriptors }, null, 2)}\n`)

  const memLines: string[] = []
  const pmDir = join(rayHome, 'state', 'personal-memory')
  if (existsSync(pmDir)) {
    for (const file of readdirSync(pmDir).filter(f => f.endsWith('.sqlite')).sort()) {
      try {
        const mdb = new DatabaseSync(join(pmDir, file), { readOnly: true })
        try {
          const tables = new Set((mdb.prepare(`SELECT name FROM sqlite_master WHERE type = 'table'`).all() as Array<{ name: string }>).map(r => r.name))
          if (tables.has('memory_records')) {
            for (const r of mdb.prepare(`SELECT id, kind, content, created_at FROM memory_records WHERE status = 'active'`).all() as Array<{ id: string; kind?: string; content: string; created_at?: number }>) {
              memLines.push(JSON.stringify({ id: r.id, kind: r.kind ?? 'semantic', content: r.content, createdAt: r.created_at ?? now }))
            }
          } else if (tables.has('memories')) {
            for (const r of mdb.prepare(`SELECT id, content FROM memories`).all() as Array<{ id: string; content: string }>) {
              memLines.push(JSON.stringify({ id: r.id, kind: 'semantic', content: r.content, createdAt: now }))
            }
          }
        } finally {
          mdb.close()
        }
      } catch { /* ignore */ }
    }
  }
  atomicWritePrivateText(join(outputDir, 'taught', 'memories.jsonl'), memLines.length > 0 ? `${memLines.join('\n')}\n` : '')

  const epLines: string[] = []
  const turnLines: string[] = []
  const epDbPath = join(rayHome, 'episodes', 'episodes.sqlite')
  if (existsSync(epDbPath)) {
    try {
      const edb = new DatabaseSync(epDbPath, { readOnly: true })
      try {
        for (const ep of edb.prepare(`SELECT * FROM ray_episodes ORDER BY started_at ASC`).all()) epLines.push(JSON.stringify(ep))
        for (const turn of edb.prepare(`SELECT * FROM ray_episode_turns ORDER BY created_at ASC, seq_start ASC`).all()) turnLines.push(JSON.stringify(turn))
      } finally {
        edb.close()
      }
    } catch { /* ignore */ }
  }
  atomicWritePrivateText(join(outputDir, 'taught', 'episodes.jsonl'), epLines.length > 0 ? `${epLines.join('\n')}\n` : '')
  atomicWritePrivateText(join(outputDir, 'taught', 'turns.jsonl'), turnLines.length > 0 ? `${turnLines.join('\n')}\n` : '')

  const reflLines: string[] = []
  const reflDir = join(rayHome, 'reflections')
  if (existsSync(reflDir)) {
    for (const file of readdirSync(reflDir).filter(f => f.endsWith('.jsonl')).sort()) {
      for (const l of readFileSync(join(reflDir, file), 'utf8').split('\n')) {
        if (l.trim()) reflLines.push(l.trim())
      }
    }
  }
  atomicWritePrivateText(join(outputDir, 'taught', 'reflections.jsonl'), reflLines.length > 0 ? `${reflLines.join('\n')}\n` : '')

  atomicWritePrivateText(join(outputDir, 'clone-meta.json'), `${JSON.stringify({
    protocol: 'ray-teaching-pack/v1',
    packId,
    teacherRayId: selfModel.rayId,
    teacherName: selfModel.name,
    exportedAt: now,
    credentialsExcluded: true,
  }, null, 2)}\n`)

  const files: Record<string, { sha256: string; bytes: number }> = {}
  let fileCount = 0
  walkRegularFilesStrict(outputDir, (fp) => {
    const rel = relative(outputDir, fp).replaceAll('\\', '/')
    if (rel === 'teaching-pack.json') return
    files[rel] = sha256File(fp)
    fileCount += 1
  })
  const stats = {
    pluginsCount: pluginDescriptors.length,
    skillsCount: skillDescriptors.length,
    memoriesCount: memLines.length,
    episodesCount: epLines.length,
    turnsCount: turnLines.length,
    reflectionsCount: reflLines.length,
  }
  atomicWritePrivateText(join(outputDir, 'teaching-pack.json'), `${JSON.stringify({
    protocol: 'ray-teaching-pack/v1',
    packId,
    exportedAt: now,
    teacher: { rayId: selfModel.rayId, name: selfModel.name },
    credentialsExcluded: true,
    files,
    capabilities: manifest?.capabilities ?? {},
    plugins: pluginDescriptors,
    skills: skillDescriptors,
    stats,
  }, null, 2)}\n`)
  fileCount += 1

  return {
    ok: true,
    sourceRayHome: rayHome,
    destination: outputDir,
    packId,
    teacherRayId: selfModel.rayId,
    teacherName: selfModel.name,
    credentialsExcluded: true,
    fileCount,
    stats,
  }
}

export function importRayTeachingPack(options: Readonly<{
  sourceDir: string
  rayHome: string
  now?: number
}>): ImportRayTeachingPackResult {
  const sourceDir = resolve(options.sourceDir)
  const rayHome = resolve(options.rayHome)
  const packPath = join(sourceDir, 'teaching-pack.json')
  const pack = readJson<{
    protocol: string
    packId: string
    teacher: { rayId: string; name: string }
    files: Record<string, { sha256: string; bytes: number }>
    capabilities: Record<string, { kind: 'skill' | 'plugin' | 'tool'; version: string; active: boolean; provenance: Record<string, unknown> }>
    plugins: Array<{ slug: string; version: string; kind: string; entryFile: string; sourceRelDir: string }>
    skills: Array<{ skillId: string; version: string; relDir: string }>
  }>(packPath)
  if (!pack || pack.protocol !== 'ray-teaching-pack/v1' || !pack.packId || !pack.teacher?.rayId) {
    throw new PurgeError(`未找到有效的 ray-teaching-pack/v1 清单：${packPath}`)
  }

  const expectedRels = new Set(Object.keys(pack.files))
  for (const [rel, meta] of Object.entries(pack.files)) {
    if (isUnsafeRel(rel)) throw new PurgeError(`传授包包含不安全路径或凭据字段：${rel}`)
    const full = resolve(sourceDir, rel)
    if (!isWithin(sourceDir, full) || !existsSync(full)) throw new PurgeError(`传授包缺少文件：${rel}`)
    const actual = sha256File(full)
    if (actual.sha256 !== meta.sha256 || actual.bytes !== meta.bytes) {
      throw new PurgeError(`传授包文件摘要不匹配（拒绝导入）：${rel}`)
    }
  }
  walkRegularFilesStrict(sourceDir, (fp) => {
    const rel = relative(sourceDir, fp).replaceAll('\\', '/')
    if (rel === 'teaching-pack.json') return
    if (isUnsafeRel(rel) || !expectedRels.has(rel)) {
      throw new PurgeError(`传授包包含未登记或凭据文件：${rel}`)
    }
  })

  if (pack.capabilities !== undefined && pack.capabilities !== null && typeof pack.capabilities === 'object') {
    for (const [capKey, capEntry] of Object.entries(pack.capabilities)) {
      const colonIdx = capKey.indexOf(':')
      const capTarget = colonIdx >= 0 ? capKey.slice(colonIdx + 1) : capKey
      if (isDeniedTeachPluginIdentifier(capKey) || isDeniedTeachPluginIdentifier(capTarget) || PROTECTED_PACK_PATH_RE.test(capKey) || CREDENTIAL_NAME_RE.test(capKey)) {
        throw new PurgeError(`传授包能力声明包含受保护路径或脊髓标识：${capKey}`)
      }
      const capText = JSON.stringify(capEntry ?? {})
      if (PROTECTED_PACK_PATH_RE.test(capText) || CREDENTIAL_NAME_RE.test(capText)) {
        throw new PurgeError(`传授包能力声明字段包含受保护路径或凭据特征：${capKey}`)
      }
    }
  }

  for (const p of pack.plugins) {
    if (isDeniedTeachPluginIdentifier(p.slug) || isUnsafeRel(p.sourceRelDir)) {
      throw new PurgeError(`RAY_HOTPLUG_DENIED: 传授插件 ${p.slug} 被安全策略拒绝`)
    }
    const pDir = resolve(sourceDir, p.sourceRelDir)
    if (!isWithin(sourceDir, pDir) || !existsSync(pDir)) {
      throw new PurgeError(`传授插件目录不存在或越界：${p.sourceRelDir}`)
    }
    const normEntry = typeof p.entryFile === 'string'
      ? p.entryFile.replaceAll('\\', '/').replace(/^\.\//u, '').trim()
      : ''
    if (isUnsafeRel(normEntry) || !isWithin(pDir, join(pDir, normEntry)) || !existsSync(join(pDir, normEntry))) {
      throw new PurgeError(`传授插件入口文件路径不安全或不存在：${p.entryFile}`)
    }
    walkRegularFilesStrict(pDir, (fp) => {
      const content = readFileSync(fp, 'utf8')
      if (relative(pDir, fp).replaceAll('\\', '/') === 'package.json') {
        try {
          const parsed = JSON.parse(content) as {
            name?: unknown
            dependencies?: unknown
            peerDependencies?: unknown
          }
          if (typeof parsed?.name === 'string' && isDeniedTeachPluginIdentifier(parsed.name)) {
            throw new PurgeError(`RAY_HOTPLUG_DENIED: 传授插件包名 ${parsed.name} 被安全策略拒绝`)
          }
          for (const section of [parsed?.dependencies, parsed?.peerDependencies]) {
            if (section !== null && typeof section === 'object' && !Array.isArray(section)) {
              for (const depKey of Object.keys(section as Record<string, unknown>)) {
                if (isDeniedTeachPluginIdentifier(depKey)) {
                  throw new PurgeError(`RAY_HOTPLUG_DENIED: 传授插件依赖 ${depKey} 被安全策略拒绝`)
                }
              }
            }
          }
        } catch (error) {
          if (error instanceof PurgeError) throw error
        }
      }
      if (/\bkernel\.json\b|\bproposals\.json\b|\benergy\.sqlite\b|credentials-keychain/iu.test(content)
        || content.replaceAll('\\', '/').includes(join(rayHome, 'kernel').replaceAll('\\', '/'))
        || content.replaceAll('\\', '/').includes(join(rayHome, 'energy').replaceAll('\\', '/'))
        || content.replaceAll('\\', '/').includes(join(rayHome, 'credentials').replaceAll('\\', '/'))) {
        throw new PurgeError(`传授插件 ${p.slug} 触及内核/精力/凭据边界，拒绝导入`)
      }
    })
  }

  for (const s of pack.skills) {
    if (
      typeof s.skillId !== 'string'
      || isUnsafeRel(s.skillId)
      || s.skillId.includes('/')
      || !/^[a-z0-9][a-z0-9._-]{0,63}$/iu.test(s.skillId)
    ) {
      throw new PurgeError(`传授包技能 ID 非法：${String(s.skillId)}`)
    }
    if (typeof s.relDir !== 'string' || isUnsafeRel(s.relDir)) {
      throw new PurgeError(`传授包技能目录路径不安全：${String(s.relDir)}`)
    }
    const sDir = resolve(sourceDir, s.relDir)
    if (!isWithin(sourceDir, sDir) || !existsSync(sDir)) {
      throw new PurgeError(`传授技能目录不存在或越界：${s.relDir}`)
    }
    walkRegularFilesStrict(sDir, (fp) => {
      const rel = relative(sDir, fp).replaceAll('\\', '/')
      if (isUnsafeRel(rel)) {
        throw new PurgeError(`传授技能包含不安全文件：${s.skillId}/${rel}`)
      }
      const content = readFileSync(fp, 'utf8')
      if (/\bkernel\.json\b|\bproposals\.json\b|\benergy\.sqlite\b|credentials-keychain/iu.test(content)) {
        throw new PurgeError(`传授技能 ${s.skillId} 触及内核/精力/凭据边界，拒绝导入`)
      }
    })
  }

  if (!existsSync(join(rayHome, 'self', 'self-model.json'))) {
    initRayHome(rayHome, options.now === undefined ? {} : { now: options.now })
  }
  const recipientSelf = readJson<{ rayId: string; name: string }>(join(rayHome, 'self', 'self-model.json'))
  if (!recipientSelf?.rayId || !recipientSelf?.name) throw new PurgeError('接收方 self-model.json 无效')
  const manifestPath = join(rayHome, 'manifest.json')
  const manifest = readJson<{
    protocol: string
    rayId: string
    schemaVersion: number
    createdAt: number
    updatedAt: number
    artifacts: Record<string, unknown>
    databases: Record<string, unknown>
    credentialHandles: unknown[]
    capabilities: Record<string, { kind: 'skill' | 'plugin' | 'tool'; version: string; active: boolean; provenance: Record<string, unknown> }>
  }>(manifestPath)
  if (!manifest) throw new PurgeError('接收方 manifest.json 无效')

  const importedPacksPath = join(rayHome, 'state', 'imported-teaching-packs.json')
  const importedLedger = readJson<Record<string, { importedAt: number; packSha256: string }>>(importedPacksPath) ?? {}
  const packSha = sha256File(packPath).sha256
  if (importedLedger[pack.packId]?.packSha256 === packSha) {
    return {
      ok: true,
      source: sourceDir,
      targetRayHome: rayHome,
      packId: pack.packId,
      teacher: pack.teacher,
      recipientRayId: recipientSelf.rayId,
      recipientName: recipientSelf.name,
      alreadyImported: true,
      identityPreserved: true,
      adoptedCapabilities: [],
      keptExistingCapabilities: [],
      verifiedPlugins: [],
      importedMemories: 0,
      importedEpisodes: 0,
      importedReflections: 0,
    }
  }

  const now = options.now ?? Date.now()
  const adoptedCapabilities: string[] = []
  const keptExistingCapabilities: string[] = []
  const verifiedPlugins: string[] = []
  const backupsPath = join(rayHome, 'state', 'taught-capability-backups.json')
  const backups = readJson<Record<string, unknown>>(backupsPath) ?? {}

  // Phase 1: Independently verify ALL candidate plugins before mutating plugins/sources or manifest.json
  const pluginsToAdopt: Array<{
    p: { slug: string; version: string; kind: string; entryFile: string; sourceRelDir: string }
    srcPluginDir: string
    existing: { kind: 'skill' | 'plugin' | 'tool'; version: string; active: boolean; provenance: Record<string, unknown> } | undefined
    verificationDigest: string | undefined
  }> = []

  for (const p of pack.plugins) {
    const capId = `plugin:${p.slug}`
    const existing = manifest.capabilities[capId]
    if (existing?.active && compareSemverStrings(existing.version, p.version) >= 0) {
      keptExistingCapabilities.push(capId)
      continue
    }
    const srcPluginDir = resolve(sourceDir, p.sourceRelDir)
    const verify = verifyTaughtPluginIsolatedSubprocess(srcPluginDir, p.entryFile, p.slug, p.version, rayHome)
    if (!verify.ok) {
      throw new PurgeError(`传授插件 ${p.slug}@${p.version} 对端独立重验证失败：${verify.reason ?? 'unknown'}`)
    }
    verifiedPlugins.push(capId)
    pluginsToAdopt.push({
      p,
      srcPluginDir,
      existing,
      verificationDigest: verify.verificationDigest,
    })
  }

  // Phase 2: Copy verified sources, update backups & manifest.capabilities
  for (const item of pluginsToAdopt) {
    const { p, srcPluginDir, existing, verificationDigest } = item
    const capId = `plugin:${p.slug}`
    if (!Object.prototype.hasOwnProperty.call(backups, capId)) backups[capId] = existing ?? null
    copyTreeFiltered(srcPluginDir, join(rayHome, 'plugins', 'sources', p.slug), true)
    manifest.capabilities[capId] = {
      kind: 'plugin',
      version: p.version,
      active: true,
      provenance: {
        origin: 'taught',
        teacherRayId: pack.teacher.rayId,
        importedAt: now,
        ...(verificationDigest ? { verificationDigest } : {}),
      },
    }
    adoptedCapabilities.push(capId)
  }

  for (const s of pack.skills) {
    const capId = `skill:${s.skillId}`
    const existing = manifest.capabilities[capId]
    if (existing?.active && compareSemverStrings(existing.version, s.version) >= 0) {
      keptExistingCapabilities.push(capId)
      continue
    }
    if (!Object.prototype.hasOwnProperty.call(backups, capId)) backups[capId] = existing ?? null
    copyTreeFiltered(resolve(sourceDir, s.relDir), join(rayHome, 'state', 'skills', s.skillId), true)
    manifest.capabilities[capId] = {
      kind: 'skill',
      version: s.version,
      active: true,
      provenance: { origin: 'taught', teacherRayId: pack.teacher.rayId, importedAt: now },
    }
    adoptedCapabilities.push(capId)
  }

  atomicWritePrivateText(backupsPath, `${JSON.stringify(backups, null, 2)}\n`)
  manifest.updatedAt = now
  atomicWritePrivateText(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`)

  let importedEpisodes = 0
  let importedMemories = 0
  let importedReflections = 0
  const memLines = existsSync(join(sourceDir, 'taught', 'memories.jsonl'))
    ? readFileSync(join(sourceDir, 'taught', 'memories.jsonl'), 'utf8').split('\n').filter(Boolean)
    : []
  const epLines = existsSync(join(sourceDir, 'taught', 'episodes.jsonl'))
    ? readFileSync(join(sourceDir, 'taught', 'episodes.jsonl'), 'utf8').split('\n').filter(Boolean)
    : []
  const turnLines = existsSync(join(sourceDir, 'taught', 'turns.jsonl'))
    ? readFileSync(join(sourceDir, 'taught', 'turns.jsonl'), 'utf8').split('\n').filter(Boolean)
    : []

  const reflSrc = join(sourceDir, 'taught', 'reflections.jsonl')
  const newRefls: Array<{ line: string; summaryText: string; createdAt: number; hash: string }> = []
  if (existsSync(reflSrc)) {
    const reflDst = join(rayHome, 'reflections', 'taught.jsonl')
    const seen = new Set<string>()
    const reflectionBaseHash = (rawLine: string): string => {
      try {
        const parsed = JSON.parse(rawLine) as Record<string, unknown>
        if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
          const copy = { ...parsed }
          delete copy['provenance']
          return sha256Text(JSON.stringify(copy))
        }
      } catch { /* non-JSON line */ }
      return sha256Text(rawLine)
    }
    if (existsSync(reflDst)) {
      for (const l of readFileSync(reflDst, 'utf8').split('\n')) {
        const c = l.trim()
        if (!c) continue
        seen.add(sha256Text(c))
        seen.add(reflectionBaseHash(c))
      }
    }
    for (const l of readFileSync(reflSrc, 'utf8').split('\n')) {
      const c = l.trim()
      if (!c) continue
      const h = sha256Text(c)
      const baseH = reflectionBaseHash(c)
      if (seen.has(h) || seen.has(baseH)) continue
      seen.add(h)
      seen.add(baseH)

      let stampedLine = c
      let summaryText = c
      let createdAt = now
      try {
        const parsed = JSON.parse(c) as Record<string, unknown>
        if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
          if (parsed['provenance'] === undefined) {
            parsed['provenance'] = {
              origin: 'taught',
              teacherRayId: pack.teacher.rayId,
              teacherName: pack.teacher.name,
              importedAt: now,
            }
          }
          stampedLine = JSON.stringify(parsed)
          const summaryField = typeof parsed['summary'] === 'string'
            ? parsed['summary']
            : typeof parsed['text'] === 'string'
              ? parsed['text']
              : typeof parsed['title'] === 'string'
                ? parsed['title']
                : c
          summaryText = summaryField
          if (typeof parsed['createdAt'] === 'number' && Number.isFinite(parsed['createdAt'])) {
            createdAt = parsed['createdAt']
          }
        }
      } catch { /* keep raw clean line */ }

      newRefls.push({
        line: stampedLine,
        summaryText,
        createdAt,
        hash: baseH,
      })
      importedReflections += 1
    }
    if (newRefls.length > 0) {
      const prev = existsSync(reflDst) ? readFileSync(reflDst, 'utf8') : ''
      atomicWritePrivateText(reflDst, `${prev}${prev && !prev.endsWith('\n') ? '\n' : ''}${newRefls.map(r => r.line).join('\n')}\n`)
    }
  }

  if (memLines.length > 0 || epLines.length > 0 || turnLines.length > 0 || newRefls.length > 0) {
    const epDbPath = join(rayHome, 'episodes', 'episodes.sqlite')
    ensurePrivateDir(dirname(epDbPath))
    const edb = new DatabaseSync(epDbPath)
    let hasFts = false
    try {
      edb.exec('PRAGMA busy_timeout = 5000;')
      edb.exec('PRAGMA journal_mode = WAL;')
      edb.exec(`
        CREATE TABLE IF NOT EXISTS ray_episodes (
          episode_id TEXT PRIMARY KEY, title TEXT NOT NULL, topic_keywords TEXT NOT NULL,
          channels_json TEXT NOT NULL, session_ids_json TEXT NOT NULL, ticket_id TEXT,
          turn_count INTEGER NOT NULL DEFAULT 0, char_count INTEGER NOT NULL DEFAULT 0,
          first_turn_id TEXT, last_turn_id TEXT, preview_text TEXT NOT NULL DEFAULT '',
          started_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, closed_at INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_ray_episodes_updated ON ray_episodes(updated_at DESC);
        CREATE TABLE IF NOT EXISTS ray_episode_turns (
          turn_id TEXT PRIMARY KEY, episode_id TEXT NOT NULL, session_id TEXT NOT NULL,
          channel TEXT NOT NULL, turn_number INTEGER NOT NULL, seq_start INTEGER NOT NULL,
          seq_end INTEGER NOT NULL, role TEXT NOT NULL CHECK(role IN ('user', 'assistant')),
          text TEXT NOT NULL, ticket_id TEXT, created_at INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_ray_episode_turns_ep ON ray_episode_turns(episode_id, seq_start);
        CREATE INDEX IF NOT EXISTS idx_ray_episode_turns_session ON ray_episode_turns(session_id, seq_start);
      `)
      try {
        edb.exec('CREATE VIRTUAL TABLE IF NOT EXISTS ray_episode_turns_fts USING fts5(turn_id UNINDEXED, episode_id UNINDEXED, text);')
        hasFts = true
      } catch { hasFts = false }

      const insertEp = edb.prepare(`
        INSERT OR IGNORE INTO ray_episodes (
          episode_id, title, topic_keywords, channels_json, session_ids_json, ticket_id,
          turn_count, char_count, first_turn_id, last_turn_id, preview_text, started_at, updated_at, closed_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `)
      const insertTurn = edb.prepare(`
        INSERT OR IGNORE INTO ray_episode_turns (
          turn_id, episode_id, session_id, channel, turn_number, seq_start, seq_end, role, text, ticket_id, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `)
      const insertFts = hasFts
        ? edb.prepare('INSERT INTO ray_episode_turns_fts (turn_id, episode_id, text) VALUES (?, ?, ?)')
        : undefined

      for (const l of epLines) {
        const ep = JSON.parse(l) as {
          episode_id: string; title: string; topic_keywords: string; channels_json: string; session_ids_json: string
          ticket_id: string | null; turn_count: number; char_count: number; first_turn_id: string | null
          last_turn_id: string | null; preview_text: string; started_at: number; updated_at: number; closed_at: number | null
        }
        const channels = JSON.parse(String(ep.channels_json ?? '[]')) as string[]
        const tc = `taught:${pack.teacher.rayId}`
        if (!channels.includes(tc)) channels.push(tc)
        const title = String(ep.title ?? '').startsWith('[传授自 ') ? String(ep.title) : `[传授自 ${pack.teacher.name}] ${String(ep.title ?? '')}`
        const r = insertEp.run(
          ep.episode_id, title, ep.topic_keywords, JSON.stringify(channels), ep.session_ids_json, ep.ticket_id ?? null,
          ep.turn_count, ep.char_count, ep.first_turn_id ?? null, ep.last_turn_id ?? null, ep.preview_text ?? '',
          ep.started_at, ep.updated_at, ep.closed_at ?? null,
        )
        if (Number(r.changes) > 0) importedEpisodes += 1
      }
      for (const l of turnLines) {
        const t = JSON.parse(l) as {
          turn_id: string; episode_id: string; session_id: string; channel: string
          turn_number: number; seq_start: number; seq_end: number; role: 'user' | 'assistant'
          text: string; ticket_id: string | null; created_at: number
        }
        const ch = String(t.channel ?? '').startsWith('taught:') ? String(t.channel) : `taught:${pack.teacher.rayId}:${String(t.channel ?? '')}`
        const r = insertTurn.run(
          t.turn_id, t.episode_id, t.session_id, ch, t.turn_number, t.seq_start, t.seq_end, t.role, t.text, t.ticket_id ?? null, t.created_at,
        )
        if (Number(r.changes) > 0) insertFts?.run(t.turn_id, t.episode_id, t.text)
      }
      if (memLines.length > 0) {
        const memPath = join(rayHome, 'state', 'taught-memories.jsonl')
        const seen = new Set<string>()
        if (existsSync(memPath)) {
          for (const ex of readFileSync(memPath, 'utf8').split('\n').filter(Boolean)) {
            try {
              const c = (JSON.parse(ex) as { content?: string }).content?.trim()
              if (c) seen.add(sha256Text(c))
            } catch { /* ignore */ }
          }
        }
        const memEpId = `ep-taught-mem-${pack.packId}`
        const newMemTurnTexts: Array<{ turnId: string; text: string; createdAt: number; seq: number }> = []
        const appended: string[] = []
        let seq = 1
        for (const l of memLines) {
          let parsed: { id?: string; kind?: string; content?: string; createdAt?: number }
          try {
            parsed = JSON.parse(l) as { id?: string; kind?: string; content?: string; createdAt?: number }
          } catch {
            continue
          }
          const clean = typeof parsed.content === 'string' ? parsed.content.trim() : ''
          if (!clean) continue
          const h = sha256Text(clean)
          if (seen.has(h)) continue
          seen.add(h)
          importedMemories += 1
          const rec = {
            id: parsed.id ?? `mem-${h.slice(0, 16)}`,
            kind: parsed.kind ?? 'semantic',
            content: clean,
            provenance: { origin: 'taught', teacherRayId: pack.teacher.rayId, teacherName: pack.teacher.name, importedAt: now },
            createdAt: parsed.createdAt ?? now,
          }
          appended.push(JSON.stringify(rec))
          newMemTurnTexts.push({ turnId: `tmem-${h.slice(0, 20)}`, text: `[传授自 ${pack.teacher.name}] ${clean}`, createdAt: rec.createdAt, seq })
          seq += 1
        }
        if (appended.length > 0) {
          const prev = existsSync(memPath) ? readFileSync(memPath, 'utf8') : ''
          atomicWritePrivateText(memPath, `${prev}${prev && !prev.endsWith('\n') ? '\n' : ''}${appended.join('\n')}\n`)
          const epRes = insertEp.run(
            memEpId,
            `[传授自 ${pack.teacher.name}] 个人记忆与经验（${pack.packId}）`,
            JSON.stringify(['传授记忆', pack.teacher.name]),
            JSON.stringify([`taught:${pack.teacher.rayId}`]),
            JSON.stringify([`teach-pack:${pack.packId}`]),
            null,
            newMemTurnTexts.length,
            newMemTurnTexts.reduce((s, item) => s + item.text.length, 0),
            newMemTurnTexts[0]!.turnId,
            newMemTurnTexts[newMemTurnTexts.length - 1]!.turnId,
            newMemTurnTexts[0]!.text.slice(0, 120),
            now,
            now,
            now,
          )
          if (Number(epRes.changes) > 0) importedEpisodes += 1
          for (const mt of newMemTurnTexts) {
            const tRes = insertTurn.run(
              mt.turnId,
              memEpId,
              `teach-pack:${pack.packId}`,
              `taught:${pack.teacher.rayId}`,
              mt.seq,
              mt.seq,
              mt.seq,
              'user',
              mt.text,
              null,
              mt.createdAt,
            )
            if (Number(tRes.changes) > 0) {
              insertFts?.run(mt.turnId, memEpId, mt.text)
            }
          }
        }
      }
      if (newRefls.length > 0) {
        const reflEpId = `ep-taught-refl-${pack.packId}`
        const reflTurnItems = newRefls.map((item, idx) => ({
          turnId: `trefl-${item.hash.slice(0, 20)}`,
          text: `[传授反思自 ${pack.teacher.name}] ${item.summaryText}`,
          createdAt: item.createdAt,
          seq: idx + 1,
        }))
        insertEp.run(
          reflEpId,
          `[传授自 ${pack.teacher.name}] 复盘与反思（${pack.packId}）`,
          JSON.stringify(['传授反思', pack.teacher.name]),
          JSON.stringify([`taught:${pack.teacher.rayId}`]),
          JSON.stringify([`teach-pack:${pack.packId}`]),
          null,
          reflTurnItems.length,
          reflTurnItems.reduce((s, item) => s + item.text.length, 0),
          reflTurnItems[0]!.turnId,
          reflTurnItems[reflTurnItems.length - 1]!.turnId,
          reflTurnItems[0]!.text.slice(0, 120),
          now,
          now,
          now,
        )
        for (const rt of reflTurnItems) {
          const tRes = insertTurn.run(
            rt.turnId,
            reflEpId,
            `teach-pack:${pack.packId}`,
            `taught:${pack.teacher.rayId}`,
            rt.seq,
            rt.seq,
            rt.seq,
            'assistant',
            rt.text,
            null,
            rt.createdAt,
          )
          if (Number(tRes.changes) > 0) {
            insertFts?.run(rt.turnId, reflEpId, rt.text)
          }
        }
      }
    } finally {
      edb.close()
    }
  }

  importedLedger[pack.packId] = { importedAt: now, packSha256: packSha }
  atomicWritePrivateText(importedPacksPath, `${JSON.stringify(importedLedger, null, 2)}\n`)

  const autoPath = join(rayHome, 'self', 'autobiography.jsonl')
  const prevAuto = existsSync(autoPath) ? readFileSync(autoPath, 'utf8') : ''
  const autoEntry = JSON.stringify({
    protocol: 'ray-autobiography/v1',
    entryId: `teach-${randomUUID()}`,
    timestamp: now,
    kind: 'migration',
    summary: `通过 CLI 导入 ${pack.teacher.name} (${pack.teacher.rayId}) 的传授包 ${pack.packId}（保留本机身份 ${recipientSelf.name}；重验证插件 ${verifiedPlugins.length}、采纳 ${adoptedCapabilities.length}、记忆 +${importedMemories}、情景 +${importedEpisodes}）。`,
    reason: 'ray-teaching-pack/v1 跨机传授导入（独立重验证 + 保留接收方身份与内核）。',
  })
  atomicWritePrivateText(autoPath, `${prevAuto}${prevAuto && !prevAuto.endsWith('\n') ? '\n' : ''}${autoEntry}\n`)

  return {
    ok: true,
    source: sourceDir,
    targetRayHome: rayHome,
    packId: pack.packId,
    teacher: pack.teacher,
    recipientRayId: recipientSelf.rayId,
    recipientName: recipientSelf.name,
    alreadyImported: false,
    identityPreserved: true,
    adoptedCapabilities,
    keptExistingCapabilities,
    verifiedPlugins,
    importedMemories,
    importedEpisodes,
    importedReflections,
  }
}

export async function runTeachCommand(
  argv: readonly string[],
  context: Readonly<{ dshHome: string; profile?: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
): Promise<number> {
  const env = context.env ?? process.env
  let subcommand: 'export' | 'import' = 'export'
  let rayHomeArg: string | undefined
  let dshHomeArg = context.dshHome
  let profileArg = context.profile
  let outputArg: string | undefined
  let sourceArg: string | undefined
  let json = Boolean(context.json)
  let help = false

  let seenSub = false
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i]!
    if (token === '--help' || token === '-h') { help = true; continue }
    if (token === '--json') { json = true; continue }
    if (token === '--ray-home' || token === '--dsh-home' || token === '--profile' || token === '--output' || token === '--source') {
      const value = argv[++i]
      if (!value || value.startsWith('--')) throw new PurgeError(`${token} 需要一个参数值`)
      if (token === '--ray-home') rayHomeArg = value
      else if (token === '--dsh-home') dshHomeArg = value
      else if (token === '--profile') profileArg = value
      else if (token === '--output') outputArg = value
      else sourceArg = value
      continue
    }
    if (!seenSub && (token === 'export' || token === 'import')) {
      subcommand = token
      seenSub = true
      continue
    }
    throw new PurgeError(`dsh-ray teach 无法识别的参数：${token}`)
  }

  if (help) {
    process.stdout.write([
      'dsh-ray teach — 导出与导入全量 Ray 传授包（ray-teaching-pack/v1，保留接收方身份与内核）',
      '',
      '用法：',
      '  dsh-ray teach export --output <dir> [--ray-home <dir>] [--json]',
      '  dsh-ray teach import --source <dir> [--ray-home <dir>] [--json]',
      '',
    ].join('\n'))
    return 0
  }

  const rayHome = resolveRayHome({
    ...(rayHomeArg === undefined ? {} : { rayHome: rayHomeArg }),
    dshHome: dshHomeArg,
    ...(profileArg === undefined ? {} : { profile: profileArg }),
    env,
  })

  if (subcommand === 'export') {
    if (!outputArg) throw new PurgeError('dsh-ray teach export 需要 --output <dir>')
    const res = exportRayTeachingPack({ rayHome, outputDir: outputArg })
    process.stdout.write(json
      ? `${JSON.stringify(res, null, 2)}\n`
      : `已导出全量传授包：${res.destination}（${res.fileCount} 文件，插件 ${res.stats.pluginsCount}、技能 ${res.stats.skillsCount}、记忆 ${res.stats.memoriesCount}、情景 ${res.stats.episodesCount}，已排除凭据与内核）\n`)
    return 0
  }

  if (!sourceArg) throw new PurgeError('dsh-ray teach import 需要 --source <dir>')
  const res = importRayTeachingPack({ sourceDir: sourceArg, rayHome })
  process.stdout.write(json
    ? `${JSON.stringify(res, null, 2)}\n`
    : `已导入传授包 ${res.packId}（传授方 ${res.teacher.name} -> 保留本机 ${res.recipientName}；重验证插件 ${res.verifiedPlugins.length}、采纳 ${res.adoptedCapabilities.length}、跳过旧版 ${res.keptExistingCapabilities.length}、记忆 +${res.importedMemories}、情景 +${res.importedEpisodes}）\n`)
  return 0
}
