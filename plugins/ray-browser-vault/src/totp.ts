import { createHmac } from 'node:crypto'

export type TotpAlgorithm = 'SHA1' | 'SHA256' | 'SHA512'

export interface ParsedTotpSecret {
  /** Uppercase RFC 4648 Base32 secret with whitespace/hyphens/padding stripped. */
  readonly secret: string
  readonly digits: number
  readonly period: number
  readonly algorithm: TotpAlgorithm
}

export interface GenerateTotpOptions {
  readonly nowMs?: number
  readonly digits?: number
  readonly period?: number
  readonly algorithm?: TotpAlgorithm
}

const BASE32_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567'
const BASE32_LOOKUP = new Map<string, number>(
  [...BASE32_ALPHABET].map((char, idx) => [char, idx]),
)

const NODE_HMAC_ALGORITHM: Readonly<Record<TotpAlgorithm, string>> = {
  SHA1: 'sha1',
  SHA256: 'sha256',
  SHA512: 'sha512',
}

function normalizeAlgorithm(raw: string | null | undefined): TotpAlgorithm {
  if (raw === null || raw === undefined || raw.trim() === '') return 'SHA1'
  const upper = raw.trim().toUpperCase().replace(/[^A-Z0-9]/g, '')
  if (upper === 'SHA1') return 'SHA1'
  if (upper === 'SHA256') return 'SHA256'
  if (upper === 'SHA512') return 'SHA512'
  throw new Error('Unsupported TOTP algorithm; expected SHA1, SHA256, or SHA512.')
}

function normalizeDigits(raw: string | number | null | undefined): number {
  if (raw === null || raw === undefined || raw === '') return 6
  const value = typeof raw === 'number' ? raw : Number.parseInt(raw, 10)
  if (!Number.isInteger(value) || value < 6 || value > 8) {
    throw new Error('Invalid TOTP digits; expected an integer between 6 and 8.')
  }
  return value
}

function normalizePeriod(raw: string | number | null | undefined): number {
  if (raw === null || raw === undefined || raw === '') return 30
  const value = typeof raw === 'number' ? raw : Number.parseInt(raw, 10)
  if (!Number.isInteger(value) || value <= 0 || value > 300) {
    throw new Error('Invalid TOTP period; expected a positive integer <= 300 seconds.')
  }
  return value
}

/**
 * Decode an RFC 4648 Base32 string (case-insensitive, tolerating spaces,
 * hyphens, and optional '=' padding) into raw bytes.
 * Never includes the secret value in thrown errors.
 */
export function decodeBase32(input: string): Buffer {
  const cleaned = input.trim().toUpperCase().replace(/[\s-]+/g, '').replace(/=+$/g, '')
  if (cleaned.length === 0) {
    throw new Error('TOTP Base32 secret cannot be empty.')
  }
  let bits = 0
  let value = 0
  const bytes: number[] = []
  for (let i = 0; i < cleaned.length; i += 1) {
    const code = BASE32_LOOKUP.get(cleaned[i]!)
    if (code === undefined) {
      throw new Error('Invalid Base32 character in TOTP secret.')
    }
    value = (value << 5) | code
    bits += 5
    if (bits >= 8) {
      bits -= 8
      bytes.push((value >>> bits) & 0xff)
    }
  }
  if (bytes.length === 0) {
    throw new Error('Decoded TOTP secret is empty.')
  }
  return Buffer.from(bytes)
}

/**
 * Parse either a raw Base32 secret or an `otpauth://totp/...` URI into
 * normalized TOTP parameters. Never leaks the secret in error messages.
 */
export function parseTotpSecretInput(rawInput: string): ParsedTotpSecret {
  const trimmed = rawInput.trim()
  if (trimmed === '') {
    throw new Error('TOTP secret input cannot be empty.')
  }
  if (/^otpauth:\/\//iu.test(trimmed)) {
    let parsedUrl: URL
    try {
      parsedUrl = new URL(trimmed)
    } catch {
      throw new Error('Malformed otpauth:// TOTP URI.')
    }
    if (parsedUrl.hostname.toLowerCase() !== 'totp') {
      throw new Error('Only otpauth://totp/ URIs are supported.')
    }
    const secretParam = parsedUrl.searchParams.get('secret')
    if (secretParam === null || secretParam.trim() === '') {
      throw new Error('otpauth://totp/ URI is missing a secret parameter.')
    }
    const normalizedSecret = secretParam.trim().toUpperCase().replace(/[\s-]+/g, '').replace(/=+$/g, '')
    // Validate Base32 decodability up front
    decodeBase32(normalizedSecret)
    return {
      secret: normalizedSecret,
      digits: normalizeDigits(parsedUrl.searchParams.get('digits')),
      period: normalizePeriod(parsedUrl.searchParams.get('period')),
      algorithm: normalizeAlgorithm(parsedUrl.searchParams.get('algorithm')),
    }
  }
  const normalizedSecret = trimmed.toUpperCase().replace(/[\s-]+/g, '').replace(/=+$/g, '')
  decodeBase32(normalizedSecret)
  return {
    secret: normalizedSecret,
    digits: 6,
    period: 30,
    algorithm: 'SHA1',
  }
}

/**
 * Normalize a user-supplied TOTP secret (raw Base32 or `otpauth://totp/...`)
 * into a canonical uppercase Base32 string (or preserving non-default otpauth
 * parameters if needed — note: canonical Base32 matches lark-blind-card when
 * default SHA1/6/30, and preserves otpauth URI only when non-default params exist).
 */
export function normalizeTotpSecretInput(rawInput: string): string {
  const parsed = parseTotpSecretInput(rawInput)
  if (parsed.algorithm === 'SHA1' && parsed.digits === 6 && parsed.period === 30) {
    return parsed.secret
  }
  const params = new URLSearchParams()
  params.set('secret', parsed.secret)
  if (parsed.algorithm !== 'SHA1') params.set('algorithm', parsed.algorithm)
  if (parsed.digits !== 6) params.set('digits', String(parsed.digits))
  if (parsed.period !== 30) params.set('period', String(parsed.period))
  return `otpauth://totp/vault?${params.toString()}`
}

/**
 * Compute an RFC 6238 TOTP code strictly inside Host memory.
 * Callers MUST NEVER log, persist, or return this code to LLM tools or RPCs.
 */
export function generateTotpCode(secretInput: string, options: GenerateTotpOptions = {}): string {
  const parsed = parseTotpSecretInput(secretInput)
  const digits = options.digits === undefined ? parsed.digits : normalizeDigits(options.digits)
  const period = options.period === undefined ? parsed.period : normalizePeriod(options.period)
  const algorithm = options.algorithm === undefined ? parsed.algorithm : normalizeAlgorithm(options.algorithm)
  const nowMs = options.nowMs ?? Date.now()
  if (!Number.isFinite(nowMs) || nowMs < 0) {
    throw new Error('Invalid timestamp for TOTP calculation.')
  }
  const counter = BigInt(Math.floor(nowMs / 1000 / period))
  const counterBuffer = Buffer.alloc(8)
  counterBuffer.writeBigUInt64BE(counter, 0)
  const key = decodeBase32(parsed.secret)
  const hmac = createHmac(NODE_HMAC_ALGORITHM[algorithm], key).update(counterBuffer).digest()
  const offset = hmac[hmac.length - 1]! & 0x0f
  const binary = ((hmac[offset]! & 0x7f) << 24)
    | ((hmac[offset + 1]! & 0xff) << 16)
    | ((hmac[offset + 2]! & 0xff) << 8)
    | (hmac[offset + 3]! & 0xff)
  const mod = 10 ** digits
  return String(binary % mod).padStart(digits, '0')
}
