import { createHmac, timingSafeEqual } from 'node:crypto'
import type { LarkCredentialVaultCard } from './types.js'

export const DEFAULT_CREDENTIAL_VAULT_SCOPE = 'dsh-ray-ray-browser-vault' as const

export type LarkCredentialVaultCallbackAction = 'submit_form' | 'cancel'

export interface LarkCredentialVaultActionPayload {
  readonly version: 1
  readonly channel: string
  readonly account: string
  readonly tenant: string
  readonly operationId: string
  readonly chatId: string
  readonly conversationKind: 'dm'
  readonly ownerUser: string
  readonly credentialScope: string
  readonly defaultSiteId: string
  readonly issuedAt: number
  readonly expiresAt: number
  readonly action: LarkCredentialVaultCallbackAction
}

export interface LarkCredentialVaultCallbackValue {
  readonly credentialVault: string
}

export class LarkCredentialVaultError extends Error {
  constructor(readonly code: 'expired' | 'invalid', message: string) {
    super(message)
    this.name = 'LarkCredentialVaultError'
  }
}

export interface VaultSitePreset {
  readonly siteId: string
  readonly label: string
  readonly loginUrl: string
}

const TOKEN_MIN_CHARS = 40
const TOKEN_MAX_CHARS = 4_096
const SIGNATURE_DOMAIN = 'dsh-lark-credential-vault:v1\0'
const payloadFields = [
  'version',
  'channel',
  'account',
  'tenant',
  'operationId',
  'chatId',
  'conversationKind',
  'ownerUser',
  'credentialScope',
  'defaultSiteId',
  'issuedAt',
  'expiresAt',
  'action',
] as const

const actions: readonly LarkCredentialVaultCallbackAction[] = ['submit_form', 'cancel']
const identifierPattern = /^[A-Za-z0-9][A-Za-z0-9._@:-]{0,255}$/u
const routeComponentPattern = /^[A-Za-z0-9][A-Za-z0-9._@/-]{0,255}$/u
const credentialScopePattern = /^[a-z][a-z0-9-]*$/u
const siteIdPattern = /^[a-z][a-z0-9-]{0,62}$/u
const base32SecretPattern = /^[A-Z2-7]{8,256}$/u
const base64urlPattern = /^[A-Za-z0-9_-]+$/u

const SITE_ID_ALIASES: Readonly<Record<string, string>> = Object.freeze({
  x: 'x',
  'x.com': 'x',
  twitter: 'x',
  'twitter.com': 'x',
})

const BUILTIN_SITE_PRESETS: Readonly<Record<string, VaultSitePreset>> = Object.freeze({
  x: {
    siteId: 'x',
    label: 'X (x.com)',
    loginUrl: 'https://x.com/i/flow/login',
  },
  github: {
    siteId: 'github',
    label: 'GitHub (github.com)',
    loginUrl: 'https://github.com/login',
  },
})

function invalid(message: string): LarkCredentialVaultError {
  return new LarkCredentialVaultError('invalid', message)
}

function validateSecret(secret: string): void {
  if (typeof secret !== 'string' || Buffer.byteLength(secret, 'utf8') < 16) {
    throw invalid('credential vault signing key is invalid')
  }
}

function routeComponent(value: unknown): value is string {
  return typeof value === 'string' && routeComponentPattern.test(value)
}

function identifier(value: unknown): value is string {
  return typeof value === 'string' && identifierPattern.test(value)
}

export function isValidCredentialVaultScope(scope: unknown): scope is string {
  return typeof scope === 'string' && credentialScopePattern.test(scope)
}

export function normalizeVaultSiteId(raw: string | undefined): string {
  if (typeof raw !== 'string') {
    throw invalid('credential vault siteId is required')
  }
  const lowered = raw.trim().toLowerCase()
  const mapped = SITE_ID_ALIASES[lowered] ?? lowered
  if (!siteIdPattern.test(mapped)) {
    throw invalid('credential vault siteId must match /^[a-z][a-z0-9-]{0,62}$/')
  }
  return mapped
}

export function defaultVaultSitePreset(siteId: string): VaultSitePreset {
  const normalized = normalizeVaultSiteId(siteId)
  return BUILTIN_SITE_PRESETS[normalized] ?? {
    siteId: normalized,
    label: normalized,
    loginUrl: '',
  }
}

export function buildCredentialVaultKey(scope: string, siteId: string): string {
  if (!isValidCredentialVaultScope(scope)) {
    throw invalid('credential vault scope is invalid')
  }
  const normalizedSiteId = normalizeVaultSiteId(siteId)
  return `${scope}/${normalizedSiteId}`
}

export function normalizeTotpSecretInput(raw: string | undefined): string | undefined {
  if (raw === undefined) return undefined
  const trimmed = raw.trim()
  if (trimmed === '') return undefined
  let candidate = trimmed
  if (/^otpauth:\/\//iu.test(trimmed)) {
    let parsed: URL
    try {
      parsed = new URL(trimmed)
    } catch {
      throw invalid('TOTP otpauth URI is invalid')
    }
    const secretParam = parsed.searchParams.get('secret')
    if (secretParam === null || secretParam.trim() === '') {
      throw invalid('TOTP otpauth URI is missing secret parameter')
    }
    candidate = secretParam
  }
  const normalized = candidate
    .replace(/[\s-]+/gu, '')
    .replace(/=+$/u, '')
    .toUpperCase()
  if (!base32SecretPattern.test(normalized)) {
    throw invalid('TOTP secret must be valid Base32 or an otpauth:// URI')
  }
  return normalized
}

export function maskAccountIdentifier(raw: string): string {
  const trimmed = raw.trim()
  if (trimmed === '') return '***'
  const atIndex = trimmed.indexOf('@')
  if (atIndex > 0 && atIndex < trimmed.length - 1) {
    const local = trimmed.slice(0, atIndex)
    const domain = trimmed.slice(atIndex + 1)
    const maskedLocal = local.length <= 2
      ? `${local[0]!}*`
      : `${local.slice(0, 2)}***${local.slice(-1)}`
    return `${maskedLocal}@${domain}`
  }
  if (trimmed.startsWith('@')) {
    const handle = trimmed.slice(1)
    if (handle.length <= 2) return `@${handle[0] ?? ''}*`
    return `@${handle.slice(0, 2)}***${handle.slice(-1)}`
  }
  if (trimmed.length <= 2) return `${trimmed[0]!}*`
  if (trimmed.length <= 5) return `${trimmed[0]!}***${trimmed.slice(-1)}`
  return `${trimmed.slice(0, 2)}***${trimmed.slice(-2)}`
}

export function redactVaultSecrets(
  text: string,
  secrets: readonly (string | undefined)[],
): string {
  let out = text
  for (const secret of secrets) {
    if (secret === undefined) continue
    const candidates = new Set<string>([secret, secret.trim()])
    for (const candidate of candidates) {
      if (candidate.length >= 3) {
        out = out.replaceAll(candidate, '[REDACTED]')
      }
    }
  }
  return out
}

function canonical(input: LarkCredentialVaultActionPayload): LarkCredentialVaultActionPayload {
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    throw invalid('credential vault action payload is invalid')
  }
  const keys = Reflect.ownKeys(input)
  if (keys.length !== payloadFields.length
    || keys.some(field => typeof field !== 'string' || !payloadFields.includes(field as (typeof payloadFields)[number]))
    || input.version !== 1
    || !routeComponent(input.channel)
    || !routeComponent(input.account)
    || !routeComponent(input.tenant)
    || !identifier(input.operationId)
    || !identifier(input.chatId)
    || input.conversationKind !== 'dm'
    || !identifier(input.ownerUser)
    || !isValidCredentialVaultScope(input.credentialScope)
    || typeof input.defaultSiteId !== 'string' || !siteIdPattern.test(input.defaultSiteId)
    || !Number.isSafeInteger(input.issuedAt) || input.issuedAt < 1
    || !Number.isSafeInteger(input.expiresAt) || input.expiresAt <= input.issuedAt
    || !actions.includes(input.action)) {
    throw invalid('credential vault action payload is invalid')
  }
  return {
    version: 1,
    channel: input.channel,
    account: input.account,
    tenant: input.tenant,
    operationId: input.operationId,
    chatId: input.chatId,
    conversationKind: 'dm',
    ownerUser: input.ownerUser,
    credentialScope: input.credentialScope,
    defaultSiteId: input.defaultSiteId,
    issuedAt: input.issuedAt,
    expiresAt: input.expiresAt,
    action: input.action,
  }
}

function tokenParts(value: unknown): readonly [string, string] | undefined {
  if (typeof value !== 'string' || value.length < TOKEN_MIN_CHARS || value.length > TOKEN_MAX_CHARS) {
    return undefined
  }
  const parts = value.split('.')
  if (parts.length !== 2 || !base64urlPattern.test(parts[0]!) || !base64urlPattern.test(parts[1]!)) {
    return undefined
  }
  return [parts[0]!, parts[1]!]
}

export function parseLarkCredentialVaultCallback(value: unknown): LarkCredentialVaultCallbackValue {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw invalid('credential vault callback value is invalid')
  }
  const keys = Reflect.ownKeys(value)
  if (keys.length !== 1 || keys[0] !== 'credentialVault') {
    throw invalid('credential vault callback value is invalid')
  }
  const callback = value as { credentialVault?: unknown }
  if (tokenParts(callback.credentialVault) === undefined) {
    throw invalid('credential vault callback value is invalid')
  }
  return { credentialVault: callback.credentialVault as string }
}

function signature(secret: string, encoded: string): Buffer {
  return createHmac('sha256', secret).update(SIGNATURE_DOMAIN).update(encoded).digest()
}

export function signLarkCredentialVaultAction(
  secret: string,
  input: LarkCredentialVaultActionPayload,
): string {
  validateSecret(secret)
  const encoded = Buffer.from(JSON.stringify(canonical(input)), 'utf8').toString('base64url')
  const token = `${encoded}.${signature(secret, encoded).toString('base64url')}`
  if (token.length > TOKEN_MAX_CHARS) throw invalid('credential vault action token is invalid')
  return token
}

export function verifyLarkCredentialVaultAction(
  secret: string,
  token: string,
  now: number,
): LarkCredentialVaultActionPayload {
  validateSecret(secret)
  if (!Number.isSafeInteger(now)) throw invalid('credential vault action token is invalid')
  const parts = tokenParts(token)
  if (parts === undefined) throw invalid('credential vault action token is invalid')

  const supplied = Buffer.from(parts[1], 'base64url')
  const decoded = Buffer.from(parts[0], 'base64url')
  const expected = signature(secret, parts[0])
  if (supplied.toString('base64url') !== parts[1]
    || decoded.toString('base64url') !== parts[0]
    || supplied.length !== expected.length
    || !timingSafeEqual(supplied, expected)) {
    throw invalid('credential vault action signature is invalid')
  }

  let payload: LarkCredentialVaultActionPayload
  try {
    payload = canonical(JSON.parse(decoded.toString('utf8')) as LarkCredentialVaultActionPayload)
  } catch (error) {
    if (error instanceof LarkCredentialVaultError) throw error
    throw invalid('credential vault action payload is invalid')
  }
  const canonicalEncoded = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url')
  if (parts[0] !== canonicalEncoded) throw invalid('credential vault action payload is not canonical')
  if (now >= payload.expiresAt) throw new LarkCredentialVaultError('expired', 'credential vault action expired')
  return payload
}

export function buildLarkCredentialVaultCardData(
  secret: string,
  input: Readonly<{
    channel: string
    account: string
    tenant: string
    operationId: string
    chatId: string
    ownerUser: string
    credentialScope: string
    siteId: string
    label?: string
    loginUrl?: string
    usernameHint?: string
    secondaryIdentifierHint?: string
    issuedAt: number
    expiresAt: number
  }>,
): LarkCredentialVaultCard {
  const defaultSiteId = normalizeVaultSiteId(input.siteId)
  const preset = defaultVaultSitePreset(defaultSiteId)
  const label = input.label !== undefined && input.label.trim() !== '' ? input.label.trim() : preset.label
  const loginUrl = input.loginUrl !== undefined && input.loginUrl.trim() !== '' ? input.loginUrl.trim() : preset.loginUrl
  const base = {
    version: 1 as const,
    channel: input.channel,
    account: input.account,
    tenant: input.tenant,
    operationId: input.operationId,
    chatId: input.chatId,
    conversationKind: 'dm' as const,
    ownerUser: input.ownerUser,
    credentialScope: input.credentialScope,
    defaultSiteId,
    issuedAt: input.issuedAt,
    expiresAt: input.expiresAt,
  }
  const sign = (action: LarkCredentialVaultCallbackAction) => ({
    credentialVault: signLarkCredentialVaultAction(secret, { ...base, action }),
  })
  return {
    siteId: defaultSiteId,
    label,
    loginUrl,
    ...(input.usernameHint !== undefined && input.usernameHint.trim() !== ''
      ? { usernameHint: input.usernameHint.trim() }
      : {}),
    ...(input.secondaryIdentifierHint !== undefined && input.secondaryIdentifierHint.trim() !== ''
      ? { secondaryIdentifierHint: input.secondaryIdentifierHint.trim() }
      : {}),
    expiresAt: input.expiresAt,
    submitValue: sign('submit_form'),
    cancelValue: sign('cancel'),
  }
}
