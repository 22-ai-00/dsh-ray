export type TrustTier =
  | 'owner-instruction'
  | 'owner-data'
  | 'trusted-system'
  | 'untrusted-external'

export type TaintSourceKind =
  | 'web-fetch'
  | 'web-search'
  | 'web-learning'
  | 'peer-bot'
  | 'forwarded-message'
  | 'quoted-external'
  | 'event-trigger'
  | 'taught-memory'
  | 'worker-tainted'
  | 'untrusted-tool'
  | 'recalled-episode'

export const ALL_TAINT_SOURCE_KINDS: readonly TaintSourceKind[] = [
  'web-fetch',
  'web-search',
  'web-learning',
  'peer-bot',
  'forwarded-message',
  'quoted-external',
  'event-trigger',
  'taught-memory',
  'worker-tainted',
  'untrusted-tool',
  'recalled-episode',
]

function escapeXmlAttrValue(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;')
    .replaceAll('\r', ' ')
    .replaceAll('\n', ' ')
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

function sanitizeXmlIdentifier(raw: string, fallback: string): string {
  const cleaned = raw.trim().replace(/[^a-zA-Z0-9_:-]/g, '_')
  if (!cleaned || !/^[a-zA-Z_]/.test(cleaned)) return fallback
  return cleaned
}

/**
 * Wraps untrusted or non-instruction data in an explicit XML-style quarantine
 * delimiter while escaping attribute values and preventing tag breakout via
 * nested `<untrusted>`, `</untrusted>`, `<data>`, `</data>`, or `<${tag}>`
 * sequences in the body.
 */
export function wrapQuarantinedData(
  tag: 'untrusted' | 'data' | (string & {}),
  attrs: Record<string, string | number | boolean | undefined>,
  body: string,
): string {
  const safeTag = sanitizeXmlIdentifier(tag, 'data')
  const attrParts: string[] = []
  for (const [rawKey, rawValue] of Object.entries(attrs)) {
    if (rawValue === undefined) continue
    const safeKey = sanitizeXmlIdentifier(rawKey, 'attr')
    attrParts.push(`${safeKey}="${escapeXmlAttrValue(String(rawValue))}"`)
  }
  const openTag = attrParts.length > 0 ? `<${safeTag} ${attrParts.join(' ')}>` : `<${safeTag}>`

  const protectedTags = Array.from(new Set(['untrusted', 'data', safeTag]))
    .map(escapeRegExp)
    .join('|')
  const tagBreakoutPattern = new RegExp(
    `<(\\/?)(${protectedTags})(?![a-zA-Z0-9_-])([^<>]*)(>?)`,
    'gi',
  )
  const safeBody = body.replace(
    tagBreakoutPattern,
    (_m, slash: string, name: string, rest: string, close: string) =>
      `&lt;${slash}${name}${rest}${close ? '&gt;' : ''}`,
  )

  if (safeBody === '') {
    return `${openTag}</${safeTag}>`
  }
  return `${openTag}\n${safeBody}\n</${safeTag}>`
}
