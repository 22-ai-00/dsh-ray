import { existsSync, realpathSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, isAbsolute, join, relative, resolve } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import {
  credentialKey,
  credentialKeyId,
  credentialKeyScope,
  type CredentialProvider,
  type CredentialRecord,
  type GrantRecord,
} from '@deepseek-ai/dsh-credentials'
import { normalizeTotpSecretInput } from './totp.js'

/** Must match `export const name` so DSH never marks vault records as orphans. */
export const CREDENTIAL_SCOPE = 'dsh-ray-ray-browser-vault'

export const SITE_ID_PATTERN = /^[a-z][a-z0-9-]{0,62}$/u

export type VaultUpdateSource = 'web-ui' | 'lark-card'

/** Exact GrantRecord payload shared with `@dsh-ray/lark-channel` blind credential cards. */
export interface VaultGrantPayload {
  readonly schemaVersion: 1
  readonly siteId: string
  readonly label: string
  readonly loginUrl: string
  readonly username: string
  readonly password?: string
  readonly totpSecret?: string
  readonly secondaryIdentifier?: string
  readonly storageStateJson?: string
  readonly notes?: string
  readonly updatedAt: number
  readonly updatedVia: VaultUpdateSource
}

/** Double-blind metadata view safe to expose to Web UI read RPCs and Agent tools. */
export interface VaultSiteSummary {
  readonly siteId: string
  readonly label: string
  readonly loginUrl: string
  readonly maskedUsername: string
  readonly secondaryIdentifier?: string
  readonly hasPassword: boolean
  readonly hasTotp: boolean
  readonly hasStorageState: boolean
  readonly hasPersistentProfile: boolean
  readonly notes?: string
  readonly updatedAt: number
  readonly updatedVia: VaultUpdateSource
}

export interface SitePreset {
  readonly siteId: string
  readonly label: string
  readonly loginUrl: string
  readonly supportsSecondaryIdentifier: boolean
}

export const SITE_PRESETS: Readonly<Record<'x' | 'github', SitePreset>> = Object.freeze({
  x: Object.freeze({
    siteId: 'x',
    label: 'X (x.com)',
    loginUrl: 'https://x.com/i/flow/login',
    supportsSecondaryIdentifier: true,
  }),
  github: Object.freeze({
    siteId: 'github',
    label: 'GitHub',
    loginUrl: 'https://github.com/login',
    supportsSecondaryIdentifier: false,
  }),
})

export interface UpsertVaultSiteInput {
  readonly siteId: string
  readonly label?: string
  readonly loginUrl?: string
  readonly username: string
  readonly password?: string
  readonly totpSecret?: string
  readonly clearTotp?: boolean
  readonly secondaryIdentifier?: string
  readonly storageStateJson?: string
  readonly clearStorageState?: boolean
  readonly notes?: string
  readonly updatedVia?: VaultUpdateSource
}

export interface ImportStorageStateInput {
  readonly siteId: string
  readonly label?: string
  readonly loginUrl?: string
  readonly username?: string
  readonly storageStateJson: string
  readonly updatedVia?: VaultUpdateSource
}

export interface PlaywrightCookieLike {
  readonly name: string
  readonly value: string
  readonly domain?: string
  readonly path?: string
  readonly url?: string
  readonly expires?: number
  readonly httpOnly?: boolean
  readonly secure?: boolean
  readonly sameSite?: 'Strict' | 'Lax' | 'None'
}

export interface NormalizedStorageState {
  readonly cookies: readonly PlaywrightCookieLike[]
  readonly origins?: readonly {
    readonly origin: string
    readonly localStorage?: readonly { readonly name: string; readonly value: string }[]
  }[]
}

const SITE_ID_ALIASES: Readonly<Record<string, string>> = Object.freeze({
  'x': 'x',
  'x.com': 'x',
  'twitter': 'x',
  'twitter.com': 'x',
  'github.com': 'github',
})

/** Normalize siteId aliases and enforce the DSH credential segment grammar. */
export function normalizeSiteId(raw: string): string {
  const trimmed = raw.trim().toLowerCase()
  const mapped = SITE_ID_ALIASES[trimmed] ?? trimmed
  if (!SITE_ID_PATTERN.test(mapped)) {
    throw new Error(
      `Invalid siteId "${raw.slice(0, 64)}": must match /^[a-z][a-z0-9-]{0,62}$/ (or alias x.com/twitter).`,
    )
  }
  return mapped
}

export function getSitePreset(siteId: string): SitePreset | undefined {
  const normalized = normalizeSiteId(siteId)
  if (normalized === 'x') return SITE_PRESETS.x
  if (normalized === 'github') return SITE_PRESETS.github
  return undefined
}

export function validateLoginUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim()
  if (trimmed === '') {
    throw new Error('loginUrl cannot be empty.')
  }
  let parsed: URL
  try {
    parsed = new URL(trimmed)
  } catch {
    throw new Error('loginUrl must be a valid http(s) URL.')
  }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
    throw new Error('loginUrl must use http: or https: protocol.')
  }
  return parsed.toString()
}

/** Mask username/email/phone for safe display without exposing full account identifier. */
export function maskUsername(raw: string): string {
  const value = raw.trim()
  if (value === '') return '(unset)'
  const atIdx = value.indexOf('@')
  if (atIdx > 0) {
    const local = value.slice(0, atIdx)
    const domain = value.slice(atIdx + 1)
    const visibleLocal = local.length <= 2 ? `${local[0] ?? '*'}*` : `${local.slice(0, 2)}***`
    return `${visibleLocal}@${domain}`
  }
  if (value.startsWith('@') && value.length > 1) {
    const handle = value.slice(1)
    const visible = handle.length <= 2 ? `${handle[0] ?? '*'}*` : `${handle.slice(0, 2)}***`
    return `@${visible}`
  }
  if (/^\+?\d[\d\s-]{5,}$/u.test(value)) {
    const compact = value.replace(/[\s-]+/g, '')
    if (compact.length >= 6) {
      return `${compact.slice(0, 3)}****${compact.slice(-2)}`
    }
  }
  if (value.length <= 2) return `${value[0] ?? '*'}*`
  if (value.length <= 5) return `${value.slice(0, 1)}***${value.slice(-1)}`
  return `${value.slice(0, 2)}***${value.slice(-2)}`
}

/** Validate and normalize Playwright storageState or Cookie array JSON without leaking cookie values in errors. */
export function parseStorageStateJson(rawJson: string): NormalizedStorageState {
  const trimmed = rawJson.trim()
  if (trimmed === '') {
    throw new Error('storageStateJson cannot be empty.')
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(trimmed)
  } catch {
    throw new Error('storageStateJson must be valid JSON (Playwright storageState object or cookies array).')
  }
  const cookiesRaw = Array.isArray(parsed)
    ? parsed
    : (parsed !== null && typeof parsed === 'object' && Array.isArray((parsed as { cookies?: unknown }).cookies))
        ? (parsed as { cookies: unknown[] }).cookies
        : undefined
  if (cookiesRaw === undefined) {
    throw new Error('storageStateJson must be a JSON array of cookies or an object with a cookies array.')
  }
  const cookies: PlaywrightCookieLike[] = []
  for (const item of cookiesRaw) {
    if (item === null || typeof item !== 'object' || Array.isArray(item)) {
      throw new Error('Each cookie entry in storageStateJson must be an object.')
    }
    const rec = item as Record<string, unknown>
    if (typeof rec['name'] !== 'string' || rec['name'].trim() === '' || typeof rec['value'] !== 'string') {
      throw new Error('Each cookie entry must include string name and value fields.')
    }
    const hasDomain = typeof rec['domain'] === 'string' && rec['domain'].trim() !== ''
    const hasUrl = typeof rec['url'] === 'string' && rec['url'].trim() !== ''
    if (!hasDomain && !hasUrl) {
      throw new Error('Each cookie entry must include either domain or url.')
    }
    const sameSiteRaw = rec['sameSite']
    let sameSite: 'Strict' | 'Lax' | 'None' | undefined
    if (typeof sameSiteRaw === 'string') {
      const lowered = sameSiteRaw.toLowerCase()
      if (lowered === 'strict') sameSite = 'Strict'
      else if (lowered === 'lax') sameSite = 'Lax'
      else if (lowered === 'none' || lowered === 'no_restriction') sameSite = 'None'
    }
    const expiresRaw = rec['expires'] ?? rec['expirationDate']
    const expires = typeof expiresRaw === 'number' && Number.isFinite(expiresRaw) ? expiresRaw : undefined
    cookies.push({
      name: rec['name'],
      value: rec['value'],
      ...(hasDomain ? { domain: String(rec['domain']) } : {}),
      ...(hasUrl ? { url: String(rec['url']) } : {}),
      ...(typeof rec['path'] === 'string' ? { path: rec['path'] } : hasDomain ? { path: '/' } : {}),
      ...(expires !== undefined ? { expires } : {}),
      ...(typeof rec['httpOnly'] === 'boolean' ? { httpOnly: rec['httpOnly'] } : {}),
      ...(typeof rec['secure'] === 'boolean' ? { secure: rec['secure'] } : {}),
      ...(sameSite !== undefined ? { sameSite } : {}),
    })
  }
  const originsRaw = !Array.isArray(parsed) && parsed !== null && typeof parsed === 'object'
    ? (parsed as { origins?: unknown }).origins
    : undefined
  const origins: NonNullable<NormalizedStorageState['origins']> extends readonly (infer T)[] ? T[] : never = []
  if (Array.isArray(originsRaw)) {
    for (const entry of originsRaw) {
      if (entry === null || typeof entry !== 'object' || Array.isArray(entry)) continue
      const rec = entry as Record<string, unknown>
      if (typeof rec['origin'] !== 'string' || rec['origin'].trim() === '') continue
      const lsRaw = Array.isArray(rec['localStorage']) ? rec['localStorage'] : []
      const localStorage = lsRaw
        .filter((kv): kv is Record<string, unknown> => kv !== null && typeof kv === 'object' && !Array.isArray(kv))
        .filter(kv => typeof kv['name'] === 'string' && typeof kv['value'] === 'string')
        .map(kv => ({ name: String(kv['name']), value: String(kv['value']) }))
      origins.push({ origin: rec['origin'], localStorage })
    }
  }
  return {
    cookies,
    ...(origins.length > 0 ? { origins } : {}),
  }
}

/** Resolve RAY_HOME (defaults to `~/.ray`). */
export function resolveRayHome(env: NodeJS.ProcessEnv = process.env): string {
  const configured = env['RAY_HOME']?.trim()
  return resolve(configured !== undefined && configured !== '' ? configured : join(homedir(), '.ray'))
}

function resolveWithExistingRealpath(targetPath: string): string {
  const resolved = resolve(targetPath)
  try {
    if (existsSync(resolved)) return realpathSync(resolved)
  } catch {
    // Fall back to walking parent segments.
  }
  const trailing: string[] = []
  let current = resolved
  while (!existsSync(current)) {
    const parent = dirname(current)
    if (parent === current) break
    trailing.unshift(relative(parent, current))
    current = parent
  }
  try {
    const base = existsSync(current) ? realpathSync(current) : current
    return resolve(base, ...trailing)
  } catch {
    return resolved
  }
}

function isInsideOrEqualPath(candidate: string, root: string): boolean {
  const rel = relative(root, candidate)
  return rel === '' || (!rel.startsWith('..') && !isAbsolute(rel))
}

/**
 * Fail closed if `targetPath` points to or inside `RAY_HOME` (`~/.ray`),
 * checking both lexical and realpath-resolved paths to prevent symlink bypass.
 */
export function assertOutsideRayHome(
  targetPath: string,
  label: string,
  env: NodeJS.ProcessEnv = process.env,
): string {
  const resolvedTarget = resolve(targetPath)
  const rayHome = resolveRayHome(env)
  if (isInsideOrEqualPath(resolvedTarget, rayHome)) {
    throw new Error(`RAY_HOME isolation violation: ${label} must not reside inside RAY_HOME (${rayHome}).`)
  }
  const realTarget = resolveWithExistingRealpath(resolvedTarget)
  const realRayHome = resolveWithExistingRealpath(rayHome)
  if (isInsideOrEqualPath(realTarget, realRayHome)) {
    throw new Error(`RAY_HOME isolation violation: ${label} resolves inside RAY_HOME (${realRayHome}).`)
  }
  return resolvedTarget
}

/** Scrub any known secret strings from diagnostic or error text before returning across a boundary. */
export function redactSecretsFromText(text: string, secrets: readonly (string | undefined)[]): string {
  let out = text
  for (const secret of secrets) {
    if (secret === undefined || secret.length < 3) continue
    if (out.includes(secret)) {
      out = out.split(secret).join('[REDACTED]')
    }
  }
  return out
}

export function extractSecretsFromPayload(payload: VaultGrantPayload | undefined): string[] {
  if (payload === undefined) return []
  const secrets: string[] = []
  if (payload.password !== undefined && payload.password !== '') secrets.push(payload.password)
  if (payload.totpSecret !== undefined && payload.totpSecret !== '') secrets.push(payload.totpSecret)
  if (payload.storageStateJson !== undefined && payload.storageStateJson !== '') {
    secrets.push(payload.storageStateJson)
    try {
      const parsed = parseStorageStateJson(payload.storageStateJson)
      for (const cookie of parsed.cookies) {
        if (cookie.value.length >= 6) secrets.push(cookie.value)
      }
    } catch {
      // Ignore unparseable legacy state when extracting redaction tokens.
    }
  }
  return secrets
}

export function parseVaultGrantPayload(record: CredentialRecord | undefined, fallbackSiteId?: string): VaultGrantPayload | undefined {
  if (record === undefined || record.kind !== 'grant') return undefined
  const raw = record.payload
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) return undefined
  const rec = raw as Record<string, unknown>
  if (rec['schemaVersion'] !== 1) return undefined
  const rawSiteId = typeof rec['siteId'] === 'string' && rec['siteId'].trim() !== ''
    ? rec['siteId']
    : fallbackSiteId
  if (rawSiteId === undefined) return undefined
  let siteId: string
  try {
    siteId = normalizeSiteId(rawSiteId)
  } catch {
    return undefined
  }
  const preset = getSitePreset(siteId)
  const label = typeof rec['label'] === 'string' && rec['label'].trim() !== ''
    ? rec['label'].trim()
    : (preset?.label ?? siteId)
  const loginUrl = typeof rec['loginUrl'] === 'string' && rec['loginUrl'].trim() !== ''
    ? rec['loginUrl'].trim()
    : (preset?.loginUrl ?? '')
  const username = typeof rec['username'] === 'string' ? rec['username'] : ''
  const password = typeof rec['password'] === 'string' && rec['password'] !== '' ? rec['password'] : undefined
  const totpSecret = typeof rec['totpSecret'] === 'string' && rec['totpSecret'].trim() !== ''
    ? rec['totpSecret'].trim()
    : undefined
  const secondaryIdentifier = typeof rec['secondaryIdentifier'] === 'string' && rec['secondaryIdentifier'].trim() !== ''
    ? rec['secondaryIdentifier'].trim()
    : undefined
  const storageStateJson = typeof rec['storageStateJson'] === 'string' && rec['storageStateJson'].trim() !== ''
    ? rec['storageStateJson'].trim()
    : undefined
  const notes = typeof rec['notes'] === 'string' && rec['notes'].trim() !== '' ? rec['notes'].trim() : undefined
  const updatedAt = typeof rec['updatedAt'] === 'number' && Number.isFinite(rec['updatedAt']) && rec['updatedAt'] >= 0
    ? Math.trunc(rec['updatedAt'])
    : 0
  const updatedVia: VaultUpdateSource = rec['updatedVia'] === 'lark-card' ? 'lark-card' : 'web-ui'
  return {
    schemaVersion: 1,
    siteId,
    label,
    loginUrl,
    username,
    ...(password !== undefined ? { password } : {}),
    ...(totpSecret !== undefined ? { totpSecret } : {}),
    ...(secondaryIdentifier !== undefined ? { secondaryIdentifier } : {}),
    ...(storageStateJson !== undefined ? { storageStateJson } : {}),
    ...(notes !== undefined ? { notes } : {}),
    updatedAt,
    updatedVia,
  }
}

export function toVaultSiteSummary(payload: VaultGrantPayload, profilesDir?: string): VaultSiteSummary {
  const hasPersistentProfile = profilesDir !== undefined && existsSync(join(profilesDir, payload.siteId))
  return {
    siteId: payload.siteId,
    label: payload.label,
    loginUrl: payload.loginUrl,
    maskedUsername: maskUsername(payload.username),
    ...(payload.secondaryIdentifier !== undefined ? { secondaryIdentifier: payload.secondaryIdentifier } : {}),
    hasPassword: payload.password !== undefined && payload.password !== '',
    hasTotp: payload.totpSecret !== undefined && payload.totpSecret !== '',
    hasStorageState: payload.storageStateJson !== undefined && payload.storageStateJson !== '',
    hasPersistentProfile,
    ...(payload.notes !== undefined ? { notes: payload.notes } : {}),
    updatedAt: payload.updatedAt,
    updatedVia: payload.updatedVia,
  }
}

/**
 * Double-blind credential vault backed exclusively by Host `ctx.credentials`
 * (`@deepseek-ai/dsh-credentials`). Never writes anything to `~/.ray`.
 */
export class CredentialVaultStore {
  constructor(private readonly ctx: Context) {}

  getProvider(): CredentialProvider | undefined {
    return this.ctx.get('credentials') as CredentialProvider | undefined
  }

  isAvailable(): boolean {
    return this.getProvider() !== undefined
  }

  private requireProvider(): CredentialProvider {
    const provider = this.getProvider()
    if (provider === undefined) {
      throw new Error('Host ctx.credentials service is unavailable; cannot access browser vault.')
    }
    return provider
  }

  /** Host-only secret read. NEVER expose the returned object to tools, RPCs, or logs. */
  async readSecretRecordForHostUse(rawSiteId: string): Promise<VaultGrantPayload | undefined> {
    const provider = this.getProvider()
    if (provider === undefined) return undefined
    const siteId = normalizeSiteId(rawSiteId)
    const key = credentialKey(CREDENTIAL_SCOPE, siteId)
    const record = await provider.readRecord(key)
    return parseVaultGrantPayload(record, siteId)
  }

  async getSiteSummary(rawSiteId: string, profilesDir?: string): Promise<VaultSiteSummary | undefined> {
    const payload = await this.readSecretRecordForHostUse(rawSiteId)
    return payload === undefined ? undefined : toVaultSiteSummary(payload, profilesDir)
  }

  async listSites(profilesDir?: string): Promise<VaultSiteSummary[]> {
    const provider = this.getProvider()
    if (provider === undefined) return []
    const entries = await provider.listRecords()
    const summaries: VaultSiteSummary[] = []
    for (const entry of entries) {
      if (credentialKeyScope(entry.key) !== CREDENTIAL_SCOPE) continue
      const siteId = credentialKeyId(entry.key)
      const record = await provider.readRecord(entry.key)
      const payload = parseVaultGrantPayload(record, siteId)
      if (payload !== undefined) {
        summaries.push(toVaultSiteSummary(payload, profilesDir))
      }
    }
    summaries.sort((a, b) => a.siteId.localeCompare(b.siteId))
    return summaries
  }

  async upsertSite(input: UpsertVaultSiteInput, profilesDir?: string): Promise<VaultSiteSummary> {
    const provider = this.requireProvider()
    const siteId = normalizeSiteId(input.siteId)
    const preset = getSitePreset(siteId)
    const key = credentialKey(CREDENTIAL_SCOPE, siteId)
    const username = input.username.trim()
    if (username === '') {
      throw new Error('username cannot be empty.')
    }
    const normalizedTotp = input.clearTotp === true
      ? undefined
      : (input.totpSecret !== undefined && input.totpSecret.trim() !== ''
          ? normalizeTotpSecretInput(input.totpSecret)
          : undefined)
    let normalizedStorageState: string | undefined
    if (input.clearStorageState !== true && input.storageStateJson !== undefined && input.storageStateJson.trim() !== '') {
      parseStorageStateJson(input.storageStateJson)
      normalizedStorageState = input.storageStateJson.trim()
    }
    const updatedVia: VaultUpdateSource = input.updatedVia ?? 'web-ui'
    const now = Date.now()
    let writtenPayload: VaultGrantPayload | undefined

    await provider.modifyRecord(key, async (current) => {
      const existing = parseVaultGrantPayload(current, siteId)
      const rawLoginUrl = input.loginUrl !== undefined && input.loginUrl.trim() !== ''
        ? input.loginUrl.trim()
        : (existing?.loginUrl ?? preset?.loginUrl ?? '')
      const loginUrl = validateLoginUrl(rawLoginUrl)
      const label = input.label !== undefined && input.label.trim() !== ''
        ? input.label.trim()
        : (existing?.label ?? preset?.label ?? siteId)
      const password = input.password !== undefined && input.password !== ''
        ? input.password
        : existing?.password
      const totpSecret = input.clearTotp === true
        ? undefined
        : (normalizedTotp ?? existing?.totpSecret)
      const secondaryIdentifier = input.secondaryIdentifier !== undefined
        ? (input.secondaryIdentifier.trim() === '' ? undefined : input.secondaryIdentifier.trim())
        : existing?.secondaryIdentifier
      const storageStateJson = input.clearStorageState === true
        ? undefined
        : (normalizedStorageState ?? existing?.storageStateJson)
      const notes = input.notes !== undefined
        ? (input.notes.trim() === '' ? undefined : input.notes.trim())
        : existing?.notes

      const nextPayload: VaultGrantPayload = {
        schemaVersion: 1,
        siteId,
        label,
        loginUrl,
        username,
        ...(password !== undefined ? { password } : {}),
        ...(totpSecret !== undefined ? { totpSecret } : {}),
        ...(secondaryIdentifier !== undefined ? { secondaryIdentifier } : {}),
        ...(storageStateJson !== undefined ? { storageStateJson } : {}),
        ...(notes !== undefined ? { notes } : {}),
        updatedAt: now,
        updatedVia,
      }
      writtenPayload = nextPayload
      const nextRecord: GrantRecord = {
        kind: 'grant',
        payload: nextPayload,
      }
      return nextRecord
    })

    if (writtenPayload === undefined) {
      throw new Error(`Failed to persist vault site "${siteId}".`)
    }
    return toVaultSiteSummary(writtenPayload, profilesDir)
  }

  async importStorageState(input: ImportStorageStateInput, profilesDir?: string): Promise<VaultSiteSummary> {
    const provider = this.requireProvider()
    const siteId = normalizeSiteId(input.siteId)
    const preset = getSitePreset(siteId)
    const key = credentialKey(CREDENTIAL_SCOPE, siteId)
    // Validate JSON structure up front without leaking cookie values.
    parseStorageStateJson(input.storageStateJson)
    const trimmedJson = input.storageStateJson.trim()
    const updatedVia: VaultUpdateSource = input.updatedVia ?? 'web-ui'
    const now = Date.now()
    let writtenPayload: VaultGrantPayload | undefined

    await provider.modifyRecord(key, async (current) => {
      const existing = parseVaultGrantPayload(current, siteId)
      const rawLoginUrl = input.loginUrl !== undefined && input.loginUrl.trim() !== ''
        ? input.loginUrl.trim()
        : (existing?.loginUrl ?? preset?.loginUrl ?? '')
      const loginUrl = validateLoginUrl(rawLoginUrl)
      const label = input.label !== undefined && input.label.trim() !== ''
        ? input.label.trim()
        : (existing?.label ?? preset?.label ?? siteId)
      const username = input.username !== undefined && input.username.trim() !== ''
        ? input.username.trim()
        : (existing?.username ?? 'cookie-session')

      const nextPayload: VaultGrantPayload = {
        schemaVersion: 1,
        siteId,
        label,
        loginUrl,
        username,
        ...(existing?.password !== undefined ? { password: existing.password } : {}),
        ...(existing?.totpSecret !== undefined ? { totpSecret: existing.totpSecret } : {}),
        ...(existing?.secondaryIdentifier !== undefined ? { secondaryIdentifier: existing.secondaryIdentifier } : {}),
        storageStateJson: trimmedJson,
        ...(existing?.notes !== undefined ? { notes: existing.notes } : {}),
        updatedAt: now,
        updatedVia,
      }
      writtenPayload = nextPayload
      const nextRecord: GrantRecord = {
        kind: 'grant',
        payload: nextPayload,
      }
      return nextRecord
    })

    if (writtenPayload === undefined) {
      throw new Error(`Failed to import storageState for site "${siteId}".`)
    }
    return toVaultSiteSummary(writtenPayload, profilesDir)
  }

  async deleteSite(rawSiteId: string): Promise<string> {
    const provider = this.requireProvider()
    const siteId = normalizeSiteId(rawSiteId)
    const key = credentialKey(CREDENTIAL_SCOPE, siteId)
    await provider.deleteRecord(key)
    return siteId
  }
}
