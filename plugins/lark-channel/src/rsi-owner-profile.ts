import { createHash } from 'node:crypto'
import { existsSync, lstatSync, realpathSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, isAbsolute, join, resolve } from 'node:path'
import { isDeepStrictEqual } from 'node:util'
import { externalPrincipalId, ownerRouteAuthorityHash, type ActiveLarkOwnerBinding } from '@dsh-ray/assistant-delivery'
import { listAutomationsLocally } from '@dsh-ray/assistant-automations'
import { isMap, isSeq, parseDocument, stringify, type YAMLMap } from 'yaml'

function fail(message: string): never { throw new Error(`rsi owner profile: ${message}`) }
function text(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value || value.trim() !== value) fail(`invalid ${label}`)
  return value
}
function path(value: unknown, home: string, label: string): string {
  const raw = text(value, label), expression = /^dshHomePath\((['"])([^'"\\]+)\1\)$/u.exec(raw)
  const resolved = expression ? join(home, expression[2]!) : raw
  if (expression && expression[2]!.split('/').some(part => !part || part === '.' || part === '..')
    || !isAbsolute(resolved) || resolve(resolved) !== resolved) fail(`${label} must be a canonical path or bounded dshHomePath expression`)
  return resolved
}
function rows(effective: string): Map<string, YAMLMap> {
  const document = parseDocument(effective, { uniqueKeys: true })
  if (document.errors.length || !isSeq(document.contents)) fail('invalid effective YAML')
  const result = new Map<string, YAMLMap>()
  for (const item of document.contents.items) {
    if (!isMap(item)) fail('invalid effective row')
    const id: unknown = item.get('id')
    if (typeof id !== 'string' || result.has(id)) fail('invalid or duplicate effective row')
    result.set(id, item)
  }
  return result
}
function config(entries: Map<string, YAMLMap>, id: string): YAMLMap {
  const entry = entries.get(id)
  const value: unknown = entry?.get('config', true)
  if (!entry || entry.get('disabled') === true || !isMap(value)) fail(`enabled ${id} config is required`)
  return value
}

/** Pure authority resolution. The caller adds a missing route only within its journaled compiler output. */
export function resolveRsiOwnerRoute(delivery: Record<string, any>, owner: ActiveLarkOwnerBinding, home: string, expectedId?: string) {
  if (owner.status !== 'active' || owner.owner?.status !== 'active' || owner.owner.role !== 'owner'
    || !owner.owner.id || !isDeepStrictEqual(owner.owner.principal, owner.principal)
    || owner.conversation.channel !== 'lark' || owner.conversation.kind !== 'dm' || owner.principal.channel !== 'lark'
    || ![owner.version, owner.generation, owner.owner.version].every(value => Number.isSafeInteger(value) && value >= 1)) fail('active owner receipt is invalid')
  const workspace = path(delivery.defaultWorkspace, home, 'Delivery workspace')
  const preset = text(delivery.defaultAgentPreset, 'Delivery preset')
  if (workspace !== owner.workspace || preset !== owner.agentPreset || delivery.policyRef !== undefined && delivery.policyRef !== owner.policyRef) fail('owner binding differs from effective delivery scope')
  const routes = delivery.ownerRoutes
  if (!Array.isArray(routes)) fail('Delivery owner routes are missing')
  const ids = new Set<string>()
  for (const route of routes) {
    if (!route || typeof route !== 'object' || Array.isArray(route)) fail('invalid owner route')
    const id = text(route.id, 'owner route id')
    if (ids.has(id)) fail('owner route id is duplicated')
    ids.add(id)
  }
  const matching = routes.filter(route => isDeepStrictEqual(route.conversation, owner.conversation))
  if (matching.length > 1) fail('no unique effective route matches active owner')
  let authority = matching[0] as Record<string, any> | undefined
  if (authority) {
    for (const key of ['principal', 'workspace', 'agentPreset', 'policyRef'] as const) {
      if (!isDeepStrictEqual(authority[key], owner[key])) fail(`owner route ${key} conflicts with active owner`)
    }
    if (!Number.isSafeInteger(authority.minimumGeneration) || authority.minimumGeneration < 1
      || authority.minimumGeneration > owner.generation) fail('owner route minimumGeneration conflicts with active owner')
  } else {
    const lineage = { owner: owner.owner.id, conversation: owner.conversation, principal: owner.principal,
      workspace, agentPreset: preset, policyRef: owner.policyRef }
    const id = `rsi-owner-${createHash('sha256').update(JSON.stringify(lineage)).digest('hex').slice(0,32)}`
    if (ids.has(id)) fail('stable owner route id conflicts with an existing route')
    authority = { id, conversation: owner.conversation, principal: owner.principal, workspace,
      agentPreset: preset, policyRef: owner.policyRef, minimumGeneration: owner.generation }
  }
  if (expectedId !== undefined && authority.id !== expectedId) fail('owner route id differs from frozen manifest')
  return { workspace, preset, principal: externalPrincipalId(owner.principal), authority,
    created: matching.length === 0,
    route: { id: authority.id as string, authorityHash: ownerRouteAuthorityHash(authority as Parameters<typeof ownerRouteAuthorityHash>[0]) } }
}

/** Resolve owner lookup independently of Recovery/Health/Heartbeat deployment. */
export function rsiOwnerBindingQuery(effective: string, home: string) {
  const entries = rows(effective), delivery = config(entries, 'dsh-ray-assistant-delivery'), lark = config(entries, 'dsh-ray-lark-channel')
  return { account: text(lark.get('account'), 'Lark account'), tenant: text(lark.get('tenant'), 'Lark tenant'),
    workspace: path(delivery.get('defaultWorkspace'), home, 'Delivery workspace'),
    agentPreset: text(delivery.get('defaultAgentPreset'), 'Delivery preset') }
}
function automations(effective: string): YAMLMap {
  const entries = rows(effective)
  const standalone = entries.get('dsh-ray-assistant-automations'), personal = entries.get('dsh-ray-personal-assistant')
  if (standalone && standalone.get('disabled') !== true) {
    if (personal && personal.get('disabled') !== true) fail('ambiguous standalone and embedded Automations providers')
    return config(entries, 'dsh-ray-assistant-automations')
  }
  const value = config(entries, 'dsh-ray-personal-assistant').get('assistantAutomations', true)
  if (!isMap(value)) fail('assistantAutomations config is required')
  return value
}
function resolveRayHomeFromEntriesWithSource(
  entries: Map<string, YAMLMap>,
  env: NodeJS.ProcessEnv = process.env,
): Readonly<{ rayHome: string | undefined; explicit: boolean }> {
  const isOff = (value: unknown): boolean => value === false || (typeof value === 'string' && ['false', 'disabled', 'off'].includes(value.trim().toLowerCase()))
  const policyEntry = entries.get('dsh-ray-assistant-policy')
  const policyCfg = policyEntry?.get('config', true)
  if (isMap(policyCfg) && policyCfg.has('rayHome')) {
    const val = policyCfg.get('rayHome')
    if (isOff(val)) return { rayHome: undefined, explicit: true }
    if (typeof val === 'string' && val.trim() !== '' && isAbsolute(val.trim())) return { rayHome: resolve(val.trim()), explicit: true }
  }
  const paEntry = entries.get('dsh-ray-personal-assistant')
  const paCfg = paEntry?.get('config', true)
  const nestedPol = isMap(paCfg) ? paCfg.get('assistantPolicy', true) : undefined
  if (isMap(nestedPol) && nestedPol.has('rayHome')) {
    const val = nestedPol.get('rayHome')
    if (isOff(val)) return { rayHome: undefined, explicit: true }
    if (typeof val === 'string' && val.trim() !== '' && isAbsolute(val.trim())) return { rayHome: resolve(val.trim()), explicit: true }
  }
  const envRay = env['RAY_HOME']
  if (isOff(envRay)) return { rayHome: undefined, explicit: true }
  if (typeof envRay === 'string' && envRay.trim() !== '' && isAbsolute(envRay.trim())) return { rayHome: resolve(envRay.trim()), explicit: true }
  const home = env['HOME']
  return { rayHome: resolve(home && isAbsolute(home) ? home : homedir(), '.ray'), explicit: false }
}

function defaultStateDbPath(entries: Map<string, YAMLMap>, home: string, pluginSlug: string, filename: string): string {
  const { rayHome, explicit } = resolveRayHomeFromEntriesWithSource(entries)
  const legacyDb = join(home, pluginSlug, filename)
  if (rayHome === undefined) return legacyDb
  const rayDb = join(rayHome, 'state', pluginSlug, filename)
  if (explicit) {
    if (existsSync(rayDb)) return rayDb
    if (existsSync(legacyDb)) return legacyDb
    return rayDb
  }
  if (existsSync(legacyDb)) return legacyDb
  if (existsSync(rayDb)) return rayDb
  return rayDb
}

export function rsiDatabasePaths(effective: string, home: string) {
  const entries = rows(effective)
  const rawDeliveryDb = config(entries, 'dsh-ray-assistant-delivery').get('databasePath')
  const rawAutoDb = automations(effective).get('databasePath')
  return {
    deliveryDatabasePath: rawDeliveryDb === undefined
      ? defaultStateDbPath(entries, home, 'assistant-delivery', 'state.sqlite')
      : path(rawDeliveryDb, home, 'Delivery database'),
    automationsDatabasePath: rawAutoDb === undefined
      ? defaultStateDbPath(entries, home, 'assistant-automations', 'state.sqlite')
      : path(rawAutoDb, home, 'Automations database'),
  }
}
export interface RsiAutomationInventory {
  databasePath: string
  schedulerEnabled: boolean
  records: ReturnType<typeof listAutomationsLocally>
}
function missingPrivateDatabase(databasePath: string): boolean {
  try { lstatSync(databasePath); return false }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error }
  // A fresh coordinator has no database directory yet. Prove absence under a
  // private physical ancestor without creating directories or masking symlinks.
  let parent = dirname(databasePath)
  for (;;) {
    try {
      const metadata = lstatSync(parent)
      if (!metadata.isDirectory() || metadata.isSymbolicLink() || realpathSync(parent) !== parent
        || metadata.uid !== process.getuid?.() || (metadata.mode & 0o077) !== 0) fail('missing Automations database has an unsafe parent')
      return true
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
      const next = dirname(parent)
      if (next === parent) fail('missing Automations database has no private parent')
      parent = next
    }
  }
}
export function rsiAutomationInventory(effective: string, home: string): RsiAutomationInventory {
  const entries = rows(effective)
  const value = automations(effective)
  const rawDb = value.get('databasePath')
  const databasePath = rawDb === undefined
    ? defaultStateDbPath(entries, home, 'assistant-automations', 'state.sqlite')
    : path(rawDb, home, 'Automations database')
  const enabled = value.get('schedulerEnabled')
  if (enabled !== undefined && typeof enabled !== 'boolean') fail('invalid schedulerEnabled')
  return { databasePath, schedulerEnabled: enabled === true,
    records: missingPrivateDatabase(databasePath) ? [] : listAutomationsLocally(databasePath).filter(record => record.status !== 'deleted') }
}
export function rsiCoordinatorAutomationDatabasePath(home: string, profile: string): string {
  return join(home, 'rsi-coordinators', profile, 'automations.sqlite')
}
export type RsiAutomationInventories = [RsiAutomationInventory, RsiAutomationInventory, RsiAutomationInventory, RsiAutomationInventory]
/** Capture both source ledgers and both destination ledgers. A coordinator switches to a private database. */
export async function captureRsiAutomationInventories(inspect: (effective: string, home: string) => Promise<RsiAutomationInventory>,
  target: string, coordinator: string, home: string, profile: string): Promise<RsiAutomationInventories> {
  const current = await Promise.all([inspect(target, home), inspect(coordinator, home)])
  const planned = current.map((value, index) => stringify([{ id: 'dsh-ray-assistant-automations', config: {
    databasePath: index === 0 ? value.databasePath : rsiCoordinatorAutomationDatabasePath(home, profile), schedulerEnabled: true,
  } }]))
  const next = await Promise.all(planned.map(value => inspect(value, home)))
  return structuredClone([...current, ...next]) as RsiAutomationInventories
}
export function assertRsiSchedulerActivation(inventories: RsiAutomationInventories, acknowledged: boolean): void {
  for (let index = 0; index < 2; index++) {
    const before = inventories[index]!, after = inventories[index + 2]!
    if (after.schedulerEnabled && (!before.schedulerEnabled || before.databasePath !== after.databasePath)
      && (before.records.length > 0 || after.records.length > 0) && !acknowledged) {
      fail('existing active or paused Automations require --ack-existing-automations before scheduler activation')
    }
  }
}
