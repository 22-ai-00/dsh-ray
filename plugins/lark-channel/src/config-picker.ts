import { createHmac, timingSafeEqual } from 'node:crypto'
import type { ConfigCategoryId, ConfigPickerIntent } from '@dsh-ray/assistant-delivery'
import type { LarkConfigPickerCard } from './types.js'

export type LarkConfigPickerCallbackAction =
  | 'switch_category'
  | 'switch_provider'
  | 'submit_form'
  | 'close'

export interface LarkConfigPickerActionPayload {
  readonly version: 1
  readonly channel: string
  readonly account: string
  readonly tenant: string
  readonly operationId: string
  readonly bindingId: string
  readonly bindingVersion: number
  readonly sessionId: string
  readonly chatId: string
  readonly conversationKind: 'dm' | 'group'
  readonly ownerUser: string
  readonly issuedAt: number
  readonly expiresAt: number
  readonly stateHash: string
  readonly category: ConfigCategoryId
  readonly action: LarkConfigPickerCallbackAction
  readonly providerId: string | null
}

export interface LarkConfigPickerCallbackValue {
  readonly configPicker: string
}

export class LarkConfigPickerError extends Error {
  constructor(readonly code: 'expired' | 'invalid', message: string) {
    super(message)
    this.name = 'LarkConfigPickerError'
  }
}

const TOKEN_MIN_CHARS = 40
const TOKEN_MAX_CHARS = 4_096
const SIGNATURE_DOMAIN = 'dsh-lark-config-picker:v1\0'
const payloadFields = [
  'version',
  'channel',
  'account',
  'tenant',
  'operationId',
  'bindingId',
  'bindingVersion',
  'sessionId',
  'chatId',
  'conversationKind',
  'ownerUser',
  'issuedAt',
  'expiresAt',
  'stateHash',
  'category',
  'action',
  'providerId',
] as const

const categories: readonly ConfigCategoryId[] = ['conversation', 'lark', 'routing', 'providers']
const actions: readonly LarkConfigPickerCallbackAction[] = [
  'switch_category',
  'switch_provider',
  'submit_form',
  'close',
]
const identifierPattern = /^[A-Za-z0-9][A-Za-z0-9._@:-]{0,255}$/u
const routeComponentPattern = /^[A-Za-z0-9][A-Za-z0-9._@/-]{0,255}$/u
const providerPattern = /^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$/u
const stateHashPattern = /^[a-f0-9]{64}$/u
const base64urlPattern = /^[A-Za-z0-9_-]+$/u

function invalid(message: string): LarkConfigPickerError {
  return new LarkConfigPickerError('invalid', message)
}

function validateSecret(secret: string): void {
  if (typeof secret !== 'string' || Buffer.byteLength(secret, 'utf8') < 16) {
    throw invalid('config picker signing key is invalid')
  }
}

function routeComponent(value: unknown): value is string {
  return typeof value === 'string' && routeComponentPattern.test(value)
}

function identifier(value: unknown): value is string {
  return typeof value === 'string' && identifierPattern.test(value)
}

function canonical(input: LarkConfigPickerActionPayload): LarkConfigPickerActionPayload {
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    throw invalid('config picker action payload is invalid')
  }
  const keys = Reflect.ownKeys(input)
  if (keys.length !== payloadFields.length
    || keys.some(field => typeof field !== 'string' || !payloadFields.includes(field as (typeof payloadFields)[number]))
    || input.version !== 1
    || !routeComponent(input.channel)
    || !routeComponent(input.account)
    || !routeComponent(input.tenant)
    || !identifier(input.operationId)
    || !identifier(input.bindingId)
    || !Number.isSafeInteger(input.bindingVersion) || input.bindingVersion < 1
    || !identifier(input.sessionId)
    || !identifier(input.chatId)
    || (input.conversationKind !== 'dm' && input.conversationKind !== 'group')
    || !identifier(input.ownerUser)
    || !Number.isSafeInteger(input.issuedAt) || input.issuedAt < 1
    || !Number.isSafeInteger(input.expiresAt) || input.expiresAt <= input.issuedAt
    || typeof input.stateHash !== 'string' || !stateHashPattern.test(input.stateHash)
    || !categories.includes(input.category)
    || !actions.includes(input.action)
    || (input.providerId !== null && (typeof input.providerId !== 'string' || !providerPattern.test(input.providerId)))) {
    throw invalid('config picker action payload is invalid')
  }
  return {
    version: 1,
    channel: input.channel,
    account: input.account,
    tenant: input.tenant,
    operationId: input.operationId,
    bindingId: input.bindingId,
    bindingVersion: input.bindingVersion,
    sessionId: input.sessionId,
    chatId: input.chatId,
    conversationKind: input.conversationKind,
    ownerUser: input.ownerUser,
    issuedAt: input.issuedAt,
    expiresAt: input.expiresAt,
    stateHash: input.stateHash,
    category: input.category,
    action: input.action,
    providerId: input.providerId,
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

export function parseLarkConfigPickerCallback(value: unknown): LarkConfigPickerCallbackValue {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw invalid('config picker callback value is invalid')
  }
  const keys = Reflect.ownKeys(value)
  if (keys.length !== 1 || keys[0] !== 'configPicker') {
    throw invalid('config picker callback value is invalid')
  }
  const callback = value as { configPicker?: unknown }
  if (tokenParts(callback.configPicker) === undefined) {
    throw invalid('config picker callback value is invalid')
  }
  return { configPicker: callback.configPicker as string }
}

function signature(secret: string, encoded: string): Buffer {
  return createHmac('sha256', secret).update(SIGNATURE_DOMAIN).update(encoded).digest()
}

export function signLarkConfigPickerAction(
  secret: string,
  input: LarkConfigPickerActionPayload,
): string {
  validateSecret(secret)
  const encoded = Buffer.from(JSON.stringify(canonical(input)), 'utf8').toString('base64url')
  const token = `${encoded}.${signature(secret, encoded).toString('base64url')}`
  if (token.length > TOKEN_MAX_CHARS) throw invalid('config picker action token is invalid')
  return token
}

export function verifyLarkConfigPickerAction(
  secret: string,
  token: string,
  now: number,
): LarkConfigPickerActionPayload {
  validateSecret(secret)
  if (!Number.isSafeInteger(now)) throw invalid('config picker action token is invalid')
  const parts = tokenParts(token)
  if (parts === undefined) throw invalid('config picker action token is invalid')

  const supplied = Buffer.from(parts[1], 'base64url')
  const decoded = Buffer.from(parts[0], 'base64url')
  const expected = signature(secret, parts[0])
  if (supplied.toString('base64url') !== parts[1]
    || decoded.toString('base64url') !== parts[0]
    || supplied.length !== expected.length
    || !timingSafeEqual(supplied, expected)) {
    throw invalid('config picker action signature is invalid')
  }

  let payload: LarkConfigPickerActionPayload
  try {
    payload = canonical(JSON.parse(decoded.toString('utf8')) as LarkConfigPickerActionPayload)
  } catch (error) {
    if (error instanceof LarkConfigPickerError) throw error
    throw invalid('config picker action payload is invalid')
  }
  const canonicalEncoded = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url')
  if (parts[0] !== canonicalEncoded) throw invalid('config picker action payload is not canonical')
  if (now >= payload.expiresAt) throw new LarkConfigPickerError('expired', 'config picker action expired')
  return payload
}

export function buildLarkConfigPickerCardData(
  picker: Readonly<ConfigPickerIntent>,
  secret: string,
  route: Readonly<{
    channel: string
    account: string
    tenant: string
    bindingId: string
    chatId: string
    ownerUser: string
  }>,
  notice?: string,
): LarkConfigPickerCard {
  const base = {
    version: 1 as const,
    channel: route.channel,
    account: route.account,
    tenant: route.tenant,
    operationId: picker.operationId,
    bindingId: route.bindingId,
    bindingVersion: picker.bindingVersion,
    sessionId: picker.sessionId,
    chatId: route.chatId,
    conversationKind: picker.conversationKind,
    ownerUser: route.ownerUser,
    issuedAt: picker.issuedAt,
    expiresAt: picker.expiresAt,
    stateHash: picker.stateHash,
  }
  const sign = (
    category: ConfigCategoryId,
    action: LarkConfigPickerCallbackAction,
    providerId: string | null = null,
  ) => ({
    configPicker: signLarkConfigPickerAction(secret, {
      ...base,
      category,
      action,
      providerId,
    }),
  })
  const activeProviderId = picker.conversationKind === 'dm'
    ? (picker.activeProviderId ?? null)
    : null

  return {
    picker,
    ...(notice === undefined ? {} : { notice }),
    switchCategorySelectValue: sign(picker.activeCategory, 'switch_category', null),
    categoryButtonValues: {
      conversation: sign('conversation', 'switch_category', null),
      lark: sign('lark', 'switch_category', null),
      routing: sign('routing', 'switch_category', null),
      providers: sign('providers', 'switch_category', null),
    },
    ...(picker.conversationKind === 'dm' && picker.activeCategory === 'providers'
      ? { switchProviderValue: sign('providers', 'switch_provider', activeProviderId) }
      : {}),
    submitValue: sign(picker.activeCategory, 'submit_form', activeProviderId),
    closeValue: sign(picker.activeCategory, 'close', null),
  }
}
