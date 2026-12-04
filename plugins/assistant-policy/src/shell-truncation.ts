import { Buffer, isUtf8 } from 'node:buffer'
import { constants as fsConstants, type Stats } from 'node:fs'
import { lstat, open, type FileHandle } from 'node:fs/promises'
import { isAbsolute } from 'node:path'
import type { PostToolDecision, ToolExecution, ToolExecutionResult } from '@deepseek-ai/dsh-tools'

type ToolValue = Extract<ToolExecutionResult, { readonly isError: false }>['value']

export const SHELL_TRUNCATION_TOOL_NAMES: ReadonlySet<string> = new Set(['bash', 'pwsh'])
export const DEFAULT_SHELL_TRUNCATION_HEAD_BYTES = 16 * 1024
export const DEFAULT_SHELL_TRUNCATION_TAIL_BYTES = 32 * 1024

export interface ShellTruncationOptions {
  readonly headBytes?: number
  readonly tailBytes?: number
}

export type SpillReadOutcome =
  | {
    readonly ok: true
    readonly kind: 'text'
    readonly text: string
    readonly totalBytes: number
    readonly truncated: false
  }
  | {
    readonly ok: true
    readonly kind: 'text'
    readonly headText: string
    readonly tailText: string
    readonly headBytes: number
    readonly tailBytes: number
    readonly omittedBytes: number
    readonly totalBytes: number
    readonly truncated: true
  }
  | {
    readonly ok: true
    readonly kind: 'binary'
    readonly totalBytes: number
    readonly reason: string
  }
  | {
    readonly ok: false
    readonly reason: 'invalid-path' | 'symlink' | 'not-regular-file' | 'unreadable' | 'race-changed'
  }

interface ResolvedBounds {
  readonly headBytes: number
  readonly tailBytes: number
}

function resolveBounds(options?: ShellTruncationOptions): ResolvedBounds {
  const headBytes = options?.headBytes ?? DEFAULT_SHELL_TRUNCATION_HEAD_BYTES
  const tailBytes = options?.tailBytes ?? DEFAULT_SHELL_TRUNCATION_TAIL_BYTES
  if (!Number.isSafeInteger(headBytes) || headBytes <= 0) {
    throw new RangeError(`shell-truncation: headBytes must be a positive safe integer, got ${String(headBytes)}`)
  }
  if (!Number.isSafeInteger(tailBytes) || tailBytes <= 0) {
    throw new RangeError(`shell-truncation: tailBytes must be a positive safe integer, got ${String(tailBytes)}`)
  }
  return { headBytes, tailBytes }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const proto = Object.getPrototypeOf(value) as unknown
  return proto === Object.prototype || proto === null
}

function utf8SequenceLength(lead: number): number | undefined {
  if (lead >= 0xc2 && lead <= 0xdf) return 2
  if (lead >= 0xe0 && lead <= 0xef) return 3
  if (lead >= 0xf0 && lead <= 0xf4) return 4
  return undefined
}

/**
 * Trim an incomplete multi-byte UTF-8 sequence at the end of a head slice so
 * decoding never emits a spurious U+FFFD at the byte boundary.
 */
export function trimTrailingIncompleteUtf8(buf: Buffer): Buffer {
  if (buf.length === 0) return buf
  const last = buf[buf.length - 1]
  if (last === undefined || (last & 0x80) === 0) return buf

  let cont = 0
  while (cont < 3 && buf.length - 1 - cont > 0) {
    const byte = buf[buf.length - 1 - cont]
    if (byte === undefined || (byte & 0xc0) !== 0x80) break
    cont += 1
  }
  const start = buf.length - 1 - cont
  const lead = buf[start]
  if (lead === undefined) return buf
  const expectedLen = utf8SequenceLength(lead)
  if (expectedLen === undefined) return buf
  const available = buf.length - start
  return available < expectedLen ? buf.subarray(0, start) : buf
}

/**
 * Skip leading UTF-8 continuation bytes at the start of a tail slice cut mid-character.
 * If 4+ consecutive continuation bytes appear, keep the buffer intact so binary/invalid
 * UTF-8 detection inspects the raw bytes accurately.
 */
export function trimLeadingIncompleteUtf8(buf: Buffer): Buffer {
  if (buf.length === 0) return buf
  let skip = 0
  while (skip < 3 && skip < buf.length) {
    const byte = buf[skip]
    if (byte === undefined || (byte & 0xc0) !== 0x80) break
    skip += 1
  }
  if (skip === 0) return buf
  if (skip === 3 && buf.length > 3) {
    const next = buf[skip]
    if (next !== undefined && (next & 0xc0) === 0x80) return buf
  }
  return buf.subarray(skip)
}

function isSuspiciousControlByte(byte: number): boolean {
  // Allow \t (0x09), \n (0x0A), \r (0x0D), and ESC (0x1B) for ANSI logs.
  if (byte === 0x7f) return true
  return byte < 0x20 && byte !== 0x09 && byte !== 0x0a && byte !== 0x0d && byte !== 0x1b
}

export function detectBinaryBuffer(buf: Buffer): { readonly binary: true; readonly reason: string } | { readonly binary: false } {
  if (buf.length === 0) return { binary: false }
  if (buf.includes(0x00)) {
    return { binary: true, reason: 'contains NUL bytes' }
  }
  let controlCount = 0
  for (let i = 0; i < buf.length; i += 1) {
    const byte = buf[i]
    if (byte !== undefined && isSuspiciousControlByte(byte)) {
      controlCount += 1
    }
  }
  if (controlCount > 0 && (controlCount / buf.length > 0.05 || (buf.length < 64 && controlCount >= 4))) {
    return { binary: true, reason: 'contains binary control bytes' }
  }
  if (!isUtf8(buf)) {
    const decoded = new TextDecoder('utf-8', { fatal: false }).decode(buf)
    let replacements = 0
    for (let i = 0; i < decoded.length; i += 1) {
      if (decoded.charCodeAt(i) === 0xfffd) replacements += 1
    }
    if (replacements > 0 && (replacements / Math.max(1, decoded.length) > 0.05 || (buf.length < 64 && replacements >= 2))) {
      return { binary: true, reason: 'non-UTF-8 binary payload' }
    }
  }
  return { binary: false }
}

function detectBinaryString(text: string): { readonly binary: true; readonly reason: string } | { readonly binary: false } {
  if (text.length === 0) return { binary: false }
  if (text.includes('\u0000')) {
    return { binary: true, reason: 'contains NUL bytes' }
  }
  let controlCount = 0
  let replacementCount = 0
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i)
    if (isSuspiciousControlByte(code)) controlCount += 1
    else if (code === 0xfffd) replacementCount += 1
  }
  if (controlCount > 0 && (controlCount / text.length > 0.05 || (text.length < 64 && controlCount >= 4))) {
    return { binary: true, reason: 'contains binary control bytes' }
  }
  if (replacementCount >= 8 && replacementCount / text.length > 0.1) {
    return { binary: true, reason: 'non-UTF-8 binary payload' }
  }
  return { binary: false }
}

function decodeLossSafeUtf8(buf: Buffer): string {
  return new TextDecoder('utf-8', { fatal: false }).decode(buf)
}

async function readRange(handle: FileHandle, offset: number, length: number): Promise<Buffer> {
  if (length <= 0) return Buffer.alloc(0)
  const target = Buffer.allocUnsafe(length)
  let filled = 0
  while (filled < length) {
    const { bytesRead } = await handle.read(target, filled, length - filled, offset + filled)
    if (bytesRead === 0) break
    filled += bytesRead
  }
  return filled === length ? target : target.subarray(0, filled)
}

export async function readBoundedSpillFile(
  spillPath: string,
  options?: ShellTruncationOptions,
): Promise<SpillReadOutcome> {
  const { headBytes, tailBytes } = resolveBounds(options)
  if (spillPath.length === 0 || spillPath.includes('\0') || !isAbsolute(spillPath)) {
    return { ok: false, reason: 'invalid-path' }
  }

  let linkStat: Stats
  try {
    linkStat = await lstat(spillPath)
  } catch {
    return { ok: false, reason: 'unreadable' }
  }
  if (linkStat.isSymbolicLink()) {
    return { ok: false, reason: 'symlink' }
  }
  if (!linkStat.isFile()) {
    return { ok: false, reason: 'not-regular-file' }
  }

  const openFlags = fsConstants.O_RDONLY | (fsConstants.O_NOFOLLOW ?? 0) | (fsConstants.O_NONBLOCK ?? 0)
  let handle: FileHandle
  try {
    handle = await open(spillPath, openFlags)
  } catch {
    return { ok: false, reason: 'unreadable' }
  }

  try {
    const fileStat = await handle.stat()
    if (!fileStat.isFile()) {
      return { ok: false, reason: 'not-regular-file' }
    }
    if (fileStat.dev !== linkStat.dev || fileStat.ino !== linkStat.ino) {
      return { ok: false, reason: 'race-changed' }
    }
    const totalBytes = fileStat.size
    if (totalBytes === 0) {
      return { ok: true, kind: 'text', text: '', totalBytes: 0, truncated: false }
    }

    if (totalBytes <= headBytes + tailBytes) {
      const fullBuf = await readRange(handle, 0, totalBytes)
      const binaryCheck = detectBinaryBuffer(fullBuf)
      if (binaryCheck.binary) {
        return { ok: true, kind: 'binary', totalBytes, reason: binaryCheck.reason }
      }
      return {
        ok: true,
        kind: 'text',
        text: decodeLossSafeUtf8(fullBuf),
        totalBytes,
        truncated: false,
      }
    }

    const [headRaw, tailRaw] = await Promise.all([
      readRange(handle, 0, headBytes),
      readRange(handle, totalBytes - tailBytes, tailBytes),
    ])
    const headTrimmed = trimTrailingIncompleteUtf8(headRaw)
    const tailTrimmed = trimLeadingIncompleteUtf8(tailRaw)

    const headBinary = detectBinaryBuffer(headTrimmed)
    if (headBinary.binary) {
      return { ok: true, kind: 'binary', totalBytes, reason: headBinary.reason }
    }
    const tailBinary = detectBinaryBuffer(tailTrimmed)
    if (tailBinary.binary) {
      return { ok: true, kind: 'binary', totalBytes, reason: tailBinary.reason }
    }

    const headText = decodeLossSafeUtf8(headTrimmed)
    const tailText = decodeLossSafeUtf8(tailTrimmed)
    const omittedBytes = Math.max(0, totalBytes - headTrimmed.length - tailTrimmed.length)
    return {
      ok: true,
      kind: 'text',
      headText,
      tailText,
      headBytes: headTrimmed.length,
      tailBytes: tailTrimmed.length,
      omittedBytes,
      totalBytes,
      truncated: true,
    }
  } catch {
    return { ok: false, reason: 'unreadable' }
  } finally {
    await handle.close().catch(() => {})
  }
}

function formatBinarySummary(
  totalBytes: number | undefined,
  reason: string,
  spillPath: string | undefined,
): string {
  const sizePart = totalBytes === undefined ? '' : `${totalBytes} bytes, `
  const pathPart = spillPath !== undefined && spillPath.length > 0 ? spillPath : '(unavailable)'
  return `Binary output omitted (${sizePart}${reason}; full output: ${pathPart})`
}

function formatSpillOutcome(
  outcome: Extract<SpillReadOutcome, { readonly ok: true }>,
  spillPath: string,
): string {
  if (outcome.kind === 'binary') {
    return formatBinarySummary(outcome.totalBytes, outcome.reason, spillPath)
  }
  if (!outcome.truncated) {
    return outcome.text
  }
  const sepBefore = outcome.headText.length > 0 && !outcome.headText.endsWith('\n') ? '\n' : ''
  const sepAfter = outcome.tailText.length > 0 && !outcome.tailText.startsWith('\n') ? '\n' : ''
  const marker = `... [output truncated: ${outcome.omittedBytes} of ${outcome.totalBytes} bytes omitted (head ${outcome.headBytes} B + tail ${outcome.tailBytes} B); full output: ${spillPath}] ...`
  return `${outcome.headText}${sepBefore}${marker}${sepAfter}${outcome.tailText}`
}

async function transformStreamRecord(
  stream: unknown,
  options?: ShellTruncationOptions,
): Promise<{ readonly changed: boolean; readonly stream: unknown }> {
  if (!isPlainObject(stream)) return { changed: false, stream }
  if (stream.truncated !== true || typeof stream.text !== 'string') {
    return { changed: false, stream }
  }
  const spillPath = typeof stream.spillPath === 'string' && stream.spillPath.length > 0
    ? stream.spillPath
    : undefined

  if (spillPath !== undefined) {
    const outcome = await readBoundedSpillFile(spillPath, options)
    if (outcome.ok) {
      const nextText = formatSpillOutcome(outcome, spillPath)
      if (nextText === stream.text) return { changed: false, stream }
      return { changed: true, stream: { ...stream, text: nextText } }
    }
  }

  const fallbackBinary = detectBinaryString(stream.text)
  if (fallbackBinary.binary) {
    const nextText = formatBinarySummary(undefined, fallbackBinary.reason, spillPath)
    if (nextText === stream.text) return { changed: false, stream }
    return { changed: true, stream: { ...stream, text: nextText } }
  }
  return { changed: false, stream }
}

export async function transformTruncatedShellValue(
  value: unknown,
  options?: ShellTruncationOptions,
): Promise<{ readonly changed: boolean; readonly value: ToolValue }> {
  if (!isPlainObject(value)) {
    return { changed: false, value: value as ToolValue }
  }
  if (value.kind === 'background' || value.kind === 'promoted') {
    return { changed: false, value: value as ToolValue }
  }

  const hasStdStreams = Object.hasOwn(value, 'stdout') || Object.hasOwn(value, 'stderr')
  if (hasStdStreams) {
    const [stdoutResult, stderrResult] = await Promise.all([
      Object.hasOwn(value, 'stdout')
        ? transformStreamRecord(value.stdout, options)
        : Promise.resolve({ changed: false, stream: undefined }),
      Object.hasOwn(value, 'stderr')
        ? transformStreamRecord(value.stderr, options)
        : Promise.resolve({ changed: false, stream: undefined }),
    ])
    if (!stdoutResult.changed && !stderrResult.changed) {
      return { changed: false, value: value as ToolValue }
    }
    return {
      changed: true,
      value: {
        ...value,
        ...(stdoutResult.changed ? { stdout: stdoutResult.stream } : {}),
        ...(stderrResult.changed ? { stderr: stderrResult.stream } : {}),
      } as ToolValue,
    }
  }

  const flatResult = await transformStreamRecord(value, options)
  if (!flatResult.changed) {
    return { changed: false, value: value as ToolValue }
  }
  return { changed: true, value: flatResult.stream as ToolValue }
}

export function createShellTruncationPostExecuteHandler(options?: ShellTruncationOptions) {
  resolveBounds(options)
  return async (
    execution: ToolExecution,
    result: Readonly<ToolExecutionResult>,
    next: () => Promise<PostToolDecision>,
  ): Promise<PostToolDecision> => {
    const decision = await next()
    if (!SHELL_TRUNCATION_TOOL_NAMES.has(execution.name)) return decision
    if (execution.signal.aborted || result.isError || decision.kind !== 'accept') return decision
    // Enforce @deepseek-ai/dsh-tools pipeline.ts:509 single content-or-value rule:
    // if a downstream listener explicitly replaced `content`, preserve it rather
    // than returning `value` alongside or in conflict with `content`.
    if (Object.hasOwn(decision, 'content') && decision.content !== undefined) return decision
    const currentValue = Object.hasOwn(decision, 'value') && decision.value !== undefined
      ? decision.value
      : result.value
    const transformed = await transformTruncatedShellValue(currentValue, options)
    if (!transformed.changed) return decision
    return {
      kind: 'accept',
      value: transformed.value,
      ...(decision.additionalContexts !== undefined ? { additionalContexts: decision.additionalContexts } : {}),
    }
  }
}
