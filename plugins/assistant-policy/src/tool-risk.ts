import { lstatSync, readlinkSync } from 'node:fs'
import { homedir } from 'node:os'
import { basename, dirname, isAbsolute, join, parse, relative, sep } from 'node:path'
import { isIP } from 'node:net'

export type ToolRiskClassification =
  | 'allow'
  | 'allow-auto'
  | 'ask-review'
  | 'ask-human'
  | 'defer-native-approval'

export const AUTO_REVIEW_APPROVAL_REASON =
  'assistant-policy: ask-review (unclassified or potentially low-risk tool action)'
export const HUMAN_APPROVAL_REASON =
  'assistant-policy: ask-human (locally detected sensitive tool action)'

export interface ToolRiskInput {
  readonly name: string
  readonly arguments: unknown
  readonly workspace: string
}

export const WRITE_TOOLS = new Set(['write', 'edit', 'apply_patch'])
const READ_ONLY_NETWORK_TOOLS = new Set(['web_fetch', 'web_search'])
// Host-owned read-only metadata that never reaches the OS, network or stored
// credentials: the acceptance catalog only lists the deployment's installed,
// already-sanitized authorities, so requiring a human approval would interrupt
// a harmless read that every owner-prepared delegation needs first.
const READ_ONLY_HOST_TOOLS = new Set(['goal_acceptance_catalog', 'capability_catalog'])
const AUTO_ONLY_COORDINATION_TOOLS = new Set(['skill'])
const NATIVE_ESCALATION_TOOLS = new Set(['bash', 'pwsh', 'write', 'edit', 'apply_patch'])
const NATIVE_ESCALATION_TARGETS = new Set(['workspace-write', 'danger-full-access'])
const BASH_ARGUMENT_KEYS = new Set([
  'command',
  'description',
  'justification',
  'run_in_background',
  'sandbox_permissions',
  'timeoutMs',
  'workdir',
])

// These are argv shapes, not shell-string prefixes. Extending this list should
// be a deliberate policy change because an unrecognised form falls back to ask.
//
// Every entry must be read-only, must not reach the network, must not read a
// credential path, and must not depend on an operand whose target could escape
// the workspace: an operand-taking command belongs in its own classifier (see
// `classifyLs`) instead. `isDeterministicallySensitive` still runs first, so a
// shape here is only reached once the raw string cleared the secret, network,
// privilege and destructive checks.
const SAFE_EXACT_COMMANDS: readonly (readonly string[])[] = [
  ['pwd'],
  ['git', 'status', '--short'],
  ['git', 'status', '--porcelain'],
  ['git', 'branch', '--show-current'],
  ['git', 'rev-parse', '--show-toplevel'],
  ['git', 'rev-parse', '--abbrev-ref', 'HEAD'],
  ['git', 'diff', '--no-ext-diff', '--stat'],
  ['git', 'diff', '--no-ext-diff', '--stat', '--cached'],
  ['git', 'diff', '--no-ext-diff', '--name-only'],
  // Explicitly bounded history reads. They take no path operand, so they cannot
  // be pointed outside the repository the workspace already contains, and the
  // row count is part of the matched shape rather than a free parameter.
  ['git', 'log', '--oneline', '-n', '10'],
  ['git', 'log', '--oneline', '-n', '20'],
  // Version probes. These are the interpreter/tool identity checks an agent
  // needs before choosing a code path, and they neither read project data nor
  // mutate anything. `npm`/`pnpm` stay out of the network-subcommand paths
  // rejected earlier because `--version` is purely local.
  ['node', '--version'],
  ['node', '-v'],
  ['npm', '--version'],
  ['pnpm', '--version'],
  ['python3', '--version'],
  ['go', 'version'],
  ['cargo', '--version'],
  ['rustc', '--version'],
  ['tsc', '--version'],
  ['git', '--version'],
  ['uname', '-s'],
  ['uname', '-m'],
]

const SAFE_LS_OPTIONS = new Set(['-1', '-a', '-al', '-l', '-la'])
const MKFS_COMMANDS = new Set([
  'mkfs',
  'mkfs.btrfs',
  'mkfs.ext2',
  'mkfs.ext3',
  'mkfs.ext4',
  'mkfs.xfs',
])
const NETWORK_COMMANDS = new Set([
  'curl',
  'ftp',
  'nc',
  'ncat',
  'rsync',
  'scp',
  'sftp',
  'ssh',
  'telnet',
  'wget',
])
const GIT_NETWORK_SUBCOMMANDS = new Set(['clone', 'fetch', 'ls-remote', 'pull', 'push'])
const PRIVILEGE_COMMANDS = new Set(['doas', 'pkexec', 'su', 'sudo'])
const BACKGROUND_COMMANDS = new Set(['disown', 'nohup', 'setsid'])
// These wrappers can substitute or inject a different command than the visible
// argv, so they stay hard-sensitive. Timing/scheduling wrappers are checked
// separately as executable heads: their operands include another executable.
const SHELL_WRAPPER_COMMANDS = new Set(['command', 'eval', 'exec', 'xargs'])
const EXECUTION_WRAPPER_COMMANDS = new Set(['time', 'timeout', 'nice', 'ionice', 'stdbuf', 'find', 'busybox', 'toybox'])
const SHELL_INTERPRETERS = new Set(['bash', 'dash', 'fish', 'sh', 'zsh'])
const CREDENTIAL_COMMANDS = new Set(['env', 'keychain', 'op', 'pass', 'printenv', 'security'])
const DESTRUCTIVE_COMMANDS = new Set(['dd', 'rm', 'shred'])
export const EXTERNAL_AGENT_CLI_COMMANDS = new Set([
  'acp',
  'agy',
  'aider',
  'claude',
  'codex',
  'cursor',
  'cursor-agent',
  'grok',
  'opencode',
  'traex',
])
const CREDENTIAL_MARKER = /(?:^|[^a-z0-9])(?:api[-_]?key|authorization|cookie|credential|password|private[-_]?key|secret|token)(?:[^a-z0-9]|$)/iu
const CREDENTIAL_PATH = /(?:^|[/\\])(?:\.aws[/\\](?:config|credentials)|\.codex[/\\]auth\.json|\.docker[/\\]config\.json|\.env(?:\.[^/\\\s]+)?|\.gnupg|\.kube[/\\]config|\.netrc|\.npmrc|\.ssh|auth\.json|credentials\.json|id_(?:ed25519|rsa))(?:$|[\s/\\])/iu
const EMBEDDED_SECRET = /(?:bearer\s+[a-z0-9._~-]+|(?:^|[^a-z0-9])(?:ghp|github_pat|sk|xox[baprs])[-_][a-z0-9_-]+)/iu
const URI_USER_INFO = /\b[a-z][a-z0-9+.-]*:\/\/[^\s/@:]+:[^\s/@]+@/iu
const PEM_PRIVATE_KEY = /-----BEGIN (?:EC |OPENSSH |PGP |RSA )?PRIVATE KEY-----/iu
const JWT_TOKEN = /\beyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\b/u
const AWS_ACCESS_KEY = /\b(?:AKIA|ASIA)[A-Z0-9]{16}\b/u

const READ_ARGUMENT_KEYS: Readonly<Record<string, ReadonlySet<string>>> = {
  read: new Set(['file_path', 'limit', 'offset', 'path']),
  read_image: new Set(['detail', 'file_path', 'path']),
  glob: new Set(['path', 'pattern']),
  grep: new Set(['include', 'path', 'pattern']),
}

function asRecord(value: unknown): Readonly<Record<string, unknown>> | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return undefined
  return value as Readonly<Record<string, unknown>>
}

function nativeEscalation(
  argumentsRecord: Readonly<Record<string, unknown>> | undefined,
): 'none' | 'valid' | 'invalid' {
  if (argumentsRecord === undefined) return 'none'
  if (!Object.hasOwn(argumentsRecord, 'sandbox_permissions')) {
    return Object.hasOwn(argumentsRecord, 'justification') ? 'invalid' : 'none'
  }
  if (typeof argumentsRecord.sandbox_permissions !== 'string'
    || !NATIVE_ESCALATION_TARGETS.has(argumentsRecord.sandbox_permissions)) return 'invalid'
  return typeof argumentsRecord.justification === 'string' && argumentsRecord.justification.trim() !== ''
    ? 'valid'
    : 'invalid'
}

type PhysicalPathState = 'dir' | 'non-dir' | 'missing'

interface PhysicalPathResolution {
  readonly path: string
  readonly state: PhysicalPathState
}

/**
 * Mirror `@deepseek-ai/dsh-fs-local`'s `expandHomePrefix`: expand a leading
 * `~`, `~/...`, or (on Windows) `~\...` to `homedir()`, keeping `~user` and
 * non-leading `~` literal. Returns `undefined` fail-closed when `homedir()` is
 * empty or non-absolute.
 */
export function expandHomePrefix(rawPath: string): string | undefined {
  if (rawPath === '~' || rawPath.startsWith('~/') || (process.platform === 'win32' && rawPath.startsWith('~\\'))) {
    const home = homedir()
    if (!home || !isAbsolute(home)) return undefined
    return `${home}${rawPath.slice(1)}`
  }
  return rawPath
}

function splitRelativeSegments(rest: string): readonly string[] {
  return process.platform === 'win32' ? rest.split(/[/\\]+/u) : rest.split('/')
}

function resolvePhysicalFromAnchor(
  anchor: PhysicalPathResolution,
  rest: string,
  depth: number,
): PhysicalPathResolution | undefined {
  let cursor = anchor.path
  let state: PhysicalPathState = anchor.state
  const segments = splitRelativeSegments(rest)

  for (const segment of segments) {
    if (segment === '' || segment === '.') continue
    if (segment === '..') {
      // Physical `..` traversal cannot cross a missing or non-directory segment
      // (matches POSIX realpath and `@deepseek-ai/dsh-fs-local` fail-closed).
      if (state !== 'dir') return undefined
      cursor = dirname(cursor)
      state = 'dir'
      continue
    }
    if (state === 'non-dir') return undefined
    const next = join(cursor, segment)
    if (state === 'missing') {
      cursor = next
      continue
    }
    try {
      const st = lstatSync(next)
      if (st.isSymbolicLink()) {
        if (depth >= 32) return undefined
        const linkTarget = readlinkSync(next)
        const resolved = resolvePhysicalWithBase(linkTarget, { path: cursor, state: 'dir' }, depth + 1)
        if (resolved === undefined) return undefined
        cursor = resolved.path
        state = resolved.state
      } else if (st.isDirectory()) {
        cursor = next
        state = 'dir'
      } else {
        cursor = next
        state = 'non-dir'
      }
    } catch (error: unknown) {
      const code = (error as NodeJS.ErrnoException | undefined)?.code
      if (code === 'ENOENT') {
        cursor = next
        state = 'missing'
      } else {
        return undefined
      }
    }
  }

  return { path: cursor, state }
}

function resolvePhysicalWithBase(
  rawPath: string,
  base: PhysicalPathResolution | undefined,
  depth: number,
): PhysicalPathResolution | undefined {
  if (depth > 32 || rawPath === '' || rawPath.includes('\0')) return undefined
  if (isAbsolute(rawPath)) {
    const parsed = parse(rawPath)
    if (!parsed.root) return undefined
    return resolvePhysicalFromAnchor({ path: parsed.root, state: 'dir' }, rawPath.slice(parsed.root.length), depth)
  }
  if (base === undefined) return undefined
  return resolvePhysicalFromAnchor(base, rawPath, depth)
}

function resolveTargetPath(target: string, baseDir: string): string | undefined {
  if (target.trim() === '' || target.includes('\0') || baseDir.trim() === '' || !isAbsolute(baseDir)) {
    return undefined
  }
  const expandedTarget = expandHomePrefix(target)
  if (expandedTarget === undefined) return undefined
  if (isAbsolute(expandedTarget)) {
    return resolvePhysicalWithBase(expandedTarget, undefined, 0)?.path
  }
  const canonicalBase = resolvePhysicalWithBase(baseDir, undefined, 0)
  if (canonicalBase === undefined || canonicalBase.state === 'non-dir') return undefined
  return resolvePhysicalWithBase(expandedTarget, canonicalBase, 0)?.path
}

export function isWorkspacePath(target: string, workspace: string): boolean {
  if (target.trim() === '' || target.includes('\0')
    || workspace.trim() === '' || !isAbsolute(workspace)) return false
  const canonicalWorkspace = resolvePhysicalWithBase(workspace, undefined, 0)
  if (canonicalWorkspace === undefined || canonicalWorkspace.state === 'non-dir') return false
  const expandedTarget = expandHomePrefix(target)
  if (expandedTarget === undefined) return false
  const canonicalTarget = resolvePhysicalWithBase(expandedTarget, canonicalWorkspace, 0)?.path
  if (canonicalTarget === undefined) return false
  const fromWorkspace = relative(canonicalWorkspace.path, canonicalTarget)
  const firstSegment = fromWorkspace.split(sep, 1)[0]
  return fromWorkspace === '' || (!isAbsolute(fromWorkspace) && firstSegment !== '..')
}

export function isCredentialSensitivePath(target: string, workspace: string): boolean {
  const expandedTarget = expandHomePrefix(target)
  if (expandedTarget === undefined) return true
  const canonicalTarget = resolveTargetPath(target, workspace)
  return CREDENTIAL_PATH.test(target)
    || CREDENTIAL_PATH.test(expandedTarget)
    || (canonicalTarget !== undefined && CREDENTIAL_PATH.test(canonicalTarget))
}

function isWorkspaceReadTarget(target: string, workspace: string): boolean {
  return isWorkspacePath(target, workspace) && !isCredentialSensitivePath(target, workspace)
}

function classifyLocalReadTarget(target: string, workspace: string): ToolRiskClassification {
  if (target.trim() === '' || target.includes('\0') || isCredentialSensitivePath(target, workspace)) return 'ask-human'
  return isWorkspacePath(target, workspace) ? 'allow' : 'allow-auto'
}

function hasOnlyKeys(
  value: Readonly<Record<string, unknown>>,
  allowed: ReadonlySet<string>,
): boolean {
  return Object.keys(value).every(key => allowed.has(key))
}

function onePathArgument(
  value: Readonly<Record<string, unknown>>,
): string | undefined {
  const keys = ['path', 'file_path'].filter(key => Object.hasOwn(value, key))
  if (keys.length !== 1) return undefined
  const path = value[keys[0]!]
  return typeof path === 'string' ? path : undefined
}

function validReadBounds(value: Readonly<Record<string, unknown>>): boolean {
  return ['offset', 'limit'].every(key => !Object.hasOwn(value, key)
    || (Number.isSafeInteger(value[key]) && (value[key] as number) >= 0))
}

function classifyReadTool(
  name: string,
  argumentsRecord: Readonly<Record<string, unknown>> | undefined,
  workspace: string,
): ToolRiskClassification {
  const allowed = READ_ARGUMENT_KEYS[name]
  if (argumentsRecord === undefined || allowed === undefined || !hasOnlyKeys(argumentsRecord, allowed)) {
    return 'ask-human'
  }
  if (name === 'read' || name === 'read_image') {
    const target = onePathArgument(argumentsRecord)
    if (target === undefined) return 'ask-human'
    const targetRisk = classifyLocalReadTarget(target, workspace)
    if (targetRisk === 'ask-human') return targetRisk
    if (name === 'read' && !validReadBounds(argumentsRecord)) return 'ask-human'
    if (name === 'read_image' && Object.hasOwn(argumentsRecord, 'detail')
      && !['auto', 'high', 'low', 'original'].includes(String(argumentsRecord.detail))) return 'ask-human'
    return targetRisk
  }
  if (typeof argumentsRecord.pattern !== 'string' || argumentsRecord.pattern.trim() === '') return 'ask-human'
  const root = argumentsRecord.path ?? workspace
  if (typeof root !== 'string') return 'ask-human'
  const rootRisk = classifyLocalReadTarget(root, workspace)
  if (rootRisk === 'ask-human') return rootRisk
  if (rootRisk === 'allow-auto' && name === 'grep' && CREDENTIAL_MARKER.test(argumentsRecord.pattern)) {
    return 'ask-human'
  }
  const resolvedRoot = resolveTargetPath(root, workspace)
  if (name === 'glob') {
    const patternRisk = resolvedRoot === undefined
      ? (isCredentialSensitivePath(argumentsRecord.pattern, workspace) ? 'ask-human' : 'allow-auto')
      : classifyLocalReadTarget(
          resolveTargetPath(argumentsRecord.pattern, resolvedRoot) ?? argumentsRecord.pattern,
          workspace,
        )
    return patternRisk === 'ask-human' ? patternRisk
      : rootRisk === 'allow-auto' || patternRisk === 'allow-auto' ? 'allow-auto' : 'allow'
  }
  if (Object.hasOwn(argumentsRecord, 'include')) {
    if (typeof argumentsRecord.include !== 'string' || argumentsRecord.include.trim() === '') return 'ask-human'
    const includeRisk = resolvedRoot === undefined
      ? (isCredentialSensitivePath(argumentsRecord.include, workspace) ? 'ask-human' : 'allow-auto')
      : classifyLocalReadTarget(
          resolveTargetPath(argumentsRecord.include, resolvedRoot) ?? argumentsRecord.include,
          workspace,
        )
    if (includeRisk === 'ask-human') return includeRisk
    if (includeRisk === 'allow-auto') return 'allow-auto'
  }
  return rootRisk
}

export function parseApplyPatchTargetPaths(patchText: unknown): readonly string[] | undefined {
  if (typeof patchText !== 'string' || patchText.length === 0 || patchText.includes('\0')) {
    return undefined
  }
  let lines = patchText.trim().split(/\r?\n/u)
  if (
    lines.length >= 4
    && (lines[0] === '<<EOF' || lines[0] === "<<'EOF'" || lines[0] === '<<"EOF"')
    && lines.at(-1)?.endsWith('EOF')
  ) {
    lines = lines.slice(1, -1)
  }
  if (lines.length < 2 || lines[0]!.trim() !== '*** Begin Patch' || lines.at(-1)!.trim() !== '*** End Patch') {
    return undefined
  }
  const paths: string[] = []
  let inUpdate = false
  let sawMoveInCurrentUpdate = false
  for (let i = 1; i < lines.length - 1; i++) {
    const rawLine = lines[i]!
    const trimmed = inUpdate ? rawLine.trimEnd() : rawLine.trim()
    if (trimmed.startsWith('*** Environment ID:')) return undefined
    if (trimmed.startsWith('*** Add File: ')) {
      inUpdate = false
      sawMoveInCurrentUpdate = false
      const p = trimmed.slice('*** Add File: '.length)
      if (!p || p.includes('\0')) return undefined
      paths.push(p)
    } else if (trimmed.startsWith('*** Delete File: ')) {
      inUpdate = false
      sawMoveInCurrentUpdate = false
      const p = trimmed.slice('*** Delete File: '.length)
      if (!p || p.includes('\0')) return undefined
      paths.push(p)
    } else if (trimmed.startsWith('*** Update File: ')) {
      inUpdate = true
      sawMoveInCurrentUpdate = false
      const p = trimmed.slice('*** Update File: '.length)
      if (!p || p.includes('\0')) return undefined
      paths.push(p)
    } else if (trimmed.startsWith('*** Move to: ')) {
      if (!inUpdate || sawMoveInCurrentUpdate) return undefined
      sawMoveInCurrentUpdate = true
      const p = trimmed.slice('*** Move to: '.length)
      if (!p || p.includes('\0')) return undefined
      paths.push(p)
    }
  }
  return paths.length > 0 ? paths : undefined
}

export function extractWriteToolTargets(
  name: string,
  argumentsRecord: Readonly<Record<string, unknown>> | undefined,
): readonly string[] | undefined {
  if (argumentsRecord === undefined) return undefined
  if (name === 'apply_patch') {
    return parseApplyPatchTargetPaths(argumentsRecord.input ?? argumentsRecord.patch)
  }
  const targets = [argumentsRecord.path, argumentsRecord.file_path]
    .filter((value): value is string => typeof value === 'string')
  return targets.length > 0 ? targets : undefined
}

export function isWriteToolContainedInWorkspace(
  name: string,
  args: unknown,
  workspace: string,
): boolean {
  const targets = extractWriteToolTargets(name, asRecord(args))
  return targets !== undefined && targets.length > 0
    && targets.every(target => isWorkspacePath(target, workspace) && !isCredentialSensitivePath(target, workspace))
}

function hasWorkspaceContainedTarget(
  name: string,
  argumentsRecord: Readonly<Record<string, unknown>> | undefined,
  workspace: string,
): boolean {
  const targets = extractWriteToolTargets(name, argumentsRecord)
  return targets !== undefined && targets.length > 0 && targets.every(target => isWorkspacePath(target, workspace))
}

/**
 * Tokenises only a deliberately small shell-free subset. It is not a shell
 * parser: quoting, expansion, control operators, globbing, comments and line
 * breaks all make the command ineligible for automatic approval.
 */
function simpleArgv(command: string): readonly string[] | undefined {
  const normalized = command.trim()
  if (normalized === '') return undefined
  if (!/^[A-Za-z0-9_@%+=:,./\- \t]+$/u.test(normalized)) return undefined
  return normalized.split(/[ \t]+/u)
}

/** Literal argv only: quoted URL queries are supported, shell evaluation is not. */
function literalCurlArgv(command: string): readonly string[] | undefined {
  if (/[$`\\]/u.test(command) || [...command].some(character => {
    const code = character.charCodeAt(0)
    return (code < 32 && code !== 9) || code === 127
  })) return undefined
  const argv: string[] = []
  let token = ''
  let started = false
  let quote: "'" | '"' | undefined
  for (const character of command) {
    if (quote !== undefined) {
      if (character === quote) quote = undefined
      else token += character
    } else if (character === "'" || character === '"') {
      quote = character
      started = true
    } else if (character === ' ' || character === '\t') {
      if (started) argv.push(token)
      token = ''
      started = false
    } else {
      if (!/[A-Za-z0-9_@%+=:,./-]/u.test(character)) return undefined
      token += character
      started = true
    }
  }
  if (quote !== undefined) return undefined
  if (started) argv.push(token)
  return argv
}

function isPublicHttpUrl(value: string): boolean {
  // Curl has its own URL globbing even inside shell quotes. Admit one literal
  // URL, not a range or a sequence; URL credentials remain human-only too.
  if (/[\s{}[\]]/u.test(value)) return false
  let url: URL
  try { url = new URL(value) } catch { return false }
  if (!/^https?:\/\//u.test(value) || (url.protocol !== 'http:' && url.protocol !== 'https:')
    || url.username !== '' || url.password !== '') return false
  const hostname = url.hostname.replace(/\.$/u, '').toLowerCase()
  if (isIP(hostname.replace(/^\[|\]$/gu, '')) !== 0
    || !hostname.includes('.') || hostname.length > 253
    || /(?:^|\.)(?:localhost|local|internal|onion|arpa)$/u.test(hostname)) return false
  return hostname.split('.').every(label => /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/u.test(label))
}

const CURL_READ_FLAGS = new Set([
  '--compressed', '--fail', '--fail-with-body', '--silent', '--show-error',
  '--location', '--head', '--include', '--globoff', '--ipv4', '--ipv6',
])
const CURL_READ_VALUE_OPTIONS = new Set([
  '--max-time', '--connect-timeout', '--max-redirs', '--user-agent',
  '--request', '--proto', '--proto-redir', '--url',
])

function isReadOnlyPublicCurl(command: string): boolean {
  if (rawCommandBearsSecret(command)) return false
  const argv = literalCurlArgv(command)
  // -q must be the first argument to suppress implicit ~/.curlrc options,
  // including credentials, uploads and output files. Do not trust wrappers or
  // another executable path merely because its basename happens to be curl.
  if (argv?.[0] !== 'curl' || (argv[1] !== '-q' && argv[1] !== '--disable')) return false
  let urlCount = 0
  let followsRedirects = false
  let restrictsRedirectProtocols = false
  const valueIsSafe = (option: string, value: string): boolean => {
    if (option === '--url') {
      urlCount += 1
      return isPublicHttpUrl(value)
    }
    if (option === '--user-agent') return value.length > 0 && value.length <= 512 && !value.startsWith('@')
    if (option === '--request') return value === 'GET' || value === 'HEAD'
    if (option === '--max-redirs') return /^(?:[0-9]|10)$/u.test(value)
    if (option === '--proto' || option === '--proto-redir') {
      if (!/^=(?:http|https)(?:,(?:http|https))?$/u.test(value)) return false
      if (option === '--proto-redir') restrictsRedirectProtocols = true
      return true
    }
    return /^(?:\d+(?:\.\d+)?|\.\d+)$/u.test(value)
      && Number(value) > 0 && Number(value) <= 120
  }
  for (let index = 2; index < argv.length; index += 1) {
    const token = argv[index]!
    if (CURL_READ_FLAGS.has(token)) {
      if (token === '--location') followsRedirects = true
      continue
    }
    if (token.startsWith('--')) {
      const separator = token.indexOf('=')
      const option = separator < 0 ? token : token.slice(0, separator)
      if (!CURL_READ_VALUE_OPTIONS.has(option)) return false
      const value = separator < 0 ? argv[++index] : token.slice(separator + 1)
      if (value === undefined || !valueIsSafe(option, value)) return false
    } else if (token.startsWith('-')) {
      // curl supports bundled short flags and attached option values. Parse
      // the complete bundle, so -fsSo/path cannot inherit the safe -fsS prefix.
      if (token === '-') return false
      for (let offset = 1; offset < token.length; offset += 1) {
        const flag = token[offset]!
        if ('fsSLIig46'.includes(flag)) {
          if (flag === 'L') followsRedirects = true
          continue
        }
        const option = ({ A: '--user-agent', m: '--max-time', X: '--request' } as Record<string, string>)[flag]
        if (option === undefined) return false
        const value = offset + 1 < token.length ? token.slice(offset + 1) : argv[++index]
        if (value === undefined || !valueIsSafe(option, value)) return false
        break
      }
    } else {
      urlCount += 1
      if (!isPublicHttpUrl(token)) return false
    }
  }
  return urlCount === 1 && (!followsRedirects || restrictsRedirectProtocols)
}

function hasUnverifiableShellExecution(command: string): boolean {
  // This is a conservative rejection scan, not a shell parser or an allow
  // decision. Unknown executable spelling must never reach Auto's ordinary
  // Bash fallback. Scan heads after separators too; parameters may still use
  // ordinary variables, while nested execution always requires a human.
  let commandHead = true
  let head = ''
  let quote: "'" | '"' | undefined
  const grammarHeads = new Set(['if', 'then', 'elif', 'else', 'for', 'while', 'until', 'do', 'case', 'function', 'select', 'coproc'])
  // Wrapper/predicate grammars move the executable position. Without proving
  // that complete nested argv, reject the wrapper itself rather than treating
  // the hidden command name as an ordinary inert argument.
  const unverifiedHead = (): boolean => grammarHeads.has(head) || EXECUTION_WRAPPER_COMMANDS.has(basename(head))
  for (let index = 0; index < command.length; index += 1) {
    const character = command[index]!
    const next = command[index + 1]
    if (quote === "'") {
      if (character === "'") quote = undefined
      continue
    }
    if (quote === '"') {
      if (character === '\\') index += 1
      else if (character === '"') quote = undefined
      else if (character === '`' || (character === '$' && next === '(')) return true
      continue
    }
    if (character === '\\') {
      if (commandHead) return true
      index += 1
      continue
    }
    if (character === "'" || character === '"') {
      if (commandHead) return true
      quote = character
      continue
    }
    if (';|&\n'.includes(character)) {
      if (unverifiedHead()) return true
      commandHead = true
      head = ''
      continue
    }
    if (commandHead) {
      if (character === ' ' || character === '\t') {
        if (head !== '') {
          if (unverifiedHead()) return true
          commandHead = false
        }
      } else {
        if (!/[A-Za-z0-9_./+-]/u.test(character)) return true
        head += character
      }
    } else if (character === '`'
      || (character === '$' && (next === '(' || next === "'" || next === '"'))
      || ((character === '<' || character === '>') && next === '(')) return true
  }
  return quote !== undefined || unverifiedHead()
}

function argvEquals(argv: readonly string[], expected: readonly string[]): boolean {
  return argv.length === expected.length && argv.every((token, index) => token === expected[index])
}

function classifyLs(
  argv: readonly string[],
  workdir: string,
  workspace: string,
): ToolRiskClassification | undefined {
  if (argv[0] !== 'ls') return undefined
  let unsupportedOption = false
  for (const token of argv.slice(1)) {
    if (token[0] === '-') {
      if (!SAFE_LS_OPTIONS.has(token)) unsupportedOption = true
      continue
    }
    const resolvedToken = resolveTargetPath(token, workdir)
    if (resolvedToken === undefined || !isWorkspaceReadTarget(resolvedToken, workspace)) return 'ask-human'
  }
  return unsupportedOption ? 'ask-review' : 'allow'
}

function commandName(argv: readonly string[]): string {
  return basename(argv[0] ?? '')
}

function isDeterministicallySensitive(argv: readonly string[], raw: string): boolean {
  const command = commandName(argv)
  if (rawCommandBearsSecret(raw)) return true
  if (/^[A-Za-z_][A-Za-z0-9_]*=/u.test(argv[0] ?? '')) return true
  if (NETWORK_COMMANDS.has(command) || PRIVILEGE_COMMANDS.has(command)
    || BACKGROUND_COMMANDS.has(command) || CREDENTIAL_COMMANDS.has(command)
    || DESTRUCTIVE_COMMANDS.has(command) || MKFS_COMMANDS.has(command)
    || SHELL_WRAPPER_COMMANDS.has(command) || EXTERNAL_AGENT_CLI_COMMANDS.has(command)) return true
  if (SHELL_INTERPRETERS.has(command) && argv.includes('-c')) return true
  if ((command === 'busybox' || command === 'toybox')
    && argv.slice(1).some(token => NETWORK_COMMANDS.has(token)
      || DESTRUCTIVE_COMMANDS.has(token) || MKFS_COMMANDS.has(token))) return true
  if (command === 'git') {
    if (argv.slice(1).some(token => GIT_NETWORK_SUBCOMMANDS.has(token))) return true
    if (argv.includes('clean')) return true
    if (argv.includes('reset') && argv.includes('--hard')) return true
    const submodule = argv.indexOf('submodule', 1)
    if (submodule >= 0 && argv.slice(submodule + 1).includes('update')) return true
  }
  // Container image transfer/authentication reaches registries with the host's
  // credentials. Package fetching (npm/pnpm/pip/cargo/...) is reviewable instead.
  if (command === 'docker'
    && argv.slice(1).some(token => token === 'pull' || token === 'push' || token === 'login')) return true
  return command === 'gh' || command === 'glab'
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&')
}

function rawMentionsCommand(raw: string, names: ReadonlySet<string>): boolean {
  const alternatives = [...names].map(escapeRegExp).join('|')
  return new RegExp(`(?:^|[^A-Za-z0-9._-])(?:${alternatives})(?=$|[^A-Za-z0-9._-])`, 'u').test(raw)
}

function rawCommandBearsSecret(raw: string): boolean {
  return CREDENTIAL_MARKER.test(raw) || CREDENTIAL_PATH.test(raw) || EMBEDDED_SECRET.test(raw)
    || URI_USER_INFO.test(raw) || PEM_PRIVATE_KEY.test(raw)
    || JWT_TOKEN.test(raw) || AWS_ACCESS_KEY.test(raw)
}

/**
 * Deliberately high-recall scan for command strings the narrow argv grammar
 * cannot tokenise (pipes, quotes, redirection, expansion). A false positive
 * only costs a human prompt; a false negative would let a hidden sensitive
 * command reach the model reviewer, so matching stays conservative.
 */
function rawCommandIsSensitive(raw: string): boolean {
  if (rawCommandBearsSecret(raw)) return true
  // Shell assignments are rejected by the quote-aware executable-head scan.
  // Do not mistake assignments inside a quoted Python/JS script for shell
  // environment changes (ordinary article parsing must stay automatic).
  if (rawMentionsCommand(raw, NETWORK_COMMANDS) || rawMentionsCommand(raw, PRIVILEGE_COMMANDS)
    || rawMentionsCommand(raw, BACKGROUND_COMMANDS) || rawMentionsCommand(raw, CREDENTIAL_COMMANDS)
    || rawMentionsCommand(raw, DESTRUCTIVE_COMMANDS) || rawMentionsCommand(raw, MKFS_COMMANDS)
    || rawMentionsCommand(raw, SHELL_WRAPPER_COMMANDS)) return true
  // Shell wrappers with -c substitute the command that actually runs.
  if (/(?:^|[^A-Za-z0-9._-])(?:bash|dash|fish|sh|zsh)(?:\s+\S+)*\s+-c(?=$|\s)/u.test(raw)) return true
  if (/(?:^|[^A-Za-z0-9._-])(?:busybox|toybox)\s+/u.test(raw)
    && rawMentionsCommand(raw, new Set([...NETWORK_COMMANDS, ...DESTRUCTIVE_COMMANDS, ...MKFS_COMMANDS]))) {
    return true
  }
  // Background operator: a bare `&`. Excludes `&&`, `&>`, and `>&digit`
  // redirection rather than treating sequencing/redirection as backgrounding.
  if (/(?<![&\d>])&(?!&|>|\s*\d\b)/u.test(raw)) return true
  if (/(?:^|[^A-Za-z0-9._-])git(?=$|[^A-Za-z0-9._-])/u.test(raw)) {
    if (/(?:^|[^A-Za-z0-9._-])(?:clone|fetch|ls-remote|pull|push)(?=$|[^A-Za-z0-9._-])/u.test(raw)) return true
    if (/\bgit\b[^;&|\n]*\bclean\b/u.test(raw)
      || (/\bgit\b[^;&|\n]*\breset\b/u.test(raw) && /\breset\b[^;&|\n]*\b--hard\b/u.test(raw))
      || (/\bgit\b[^;&|\n]*\bsubmodule\b/u.test(raw) && /\bsubmodule\b[^;&|\n]*\bupdate\b/u.test(raw))) return true
  }
  if (/\bdocker\b[^;&|\n]*\b(?:pull|push|login)\b/u.test(raw)) return true
  return rawMentionsCommand(raw, new Set(['gh', 'glab', ...EXTERNAL_AGENT_CLI_COMMANDS]))
}

export function extractExternalAgentCliTarget(name: string, args: unknown): string | undefined {
  const rec = asRecord(args)
  if (rec === undefined) return undefined
  if (name === 'action_shell_exec') {
    const exe = typeof rec.executable === 'string' ? rec.executable : ''
    const base = basename(exe).toLowerCase()
    const cliArgs = Array.isArray(rec.args) ? rec.args.map(String) : []
    if (EXTERNAL_AGENT_CLI_COMMANDS.has(base)) return `${base} ${cliArgs.join(' ')}`.trim()
    const raw = [exe, ...cliArgs].join(' ')
    if (rawMentionsCommand(raw, EXTERNAL_AGENT_CLI_COMMANDS)) return raw
    return undefined
  }
  if (name === 'bash' || name === 'pwsh' || name === 'run_code') {
    const text = typeof rec.command === 'string'
      ? rec.command
      : typeof rec.script === 'string'
        ? rec.script
        : typeof rec.code === 'string'
          ? rec.code
          : ''
    if (text === '') return undefined
    for (const cli of EXTERNAL_AGENT_CLI_COMMANDS) {
      if (rawMentionsCommand(text, new Set([cli]))) {
        return `${cli}: ${text.slice(0, 120)}`
      }
    }
  }
  return undefined
}

function classifyBash(
  argumentsRecord: Readonly<Record<string, unknown>> | undefined,
  workspace: string,
): ToolRiskClassification {
  if (argumentsRecord === undefined || typeof argumentsRecord.command !== 'string'
    || !hasOnlyKeys(argumentsRecord, BASH_ARGUMENT_KEYS)) return 'ask-human'
  if (Object.hasOwn(argumentsRecord, 'description')
    && (typeof argumentsRecord.description !== 'string' || argumentsRecord.description.trim() === '')) {
    return 'ask-human'
  }
  if (Object.hasOwn(argumentsRecord, 'timeoutMs')
    && (typeof argumentsRecord.timeoutMs !== 'number'
      || !Number.isFinite(argumentsRecord.timeoutMs) || argumentsRecord.timeoutMs <= 0)) {
    return 'ask-human'
  }
  const workdir = argumentsRecord.workdir ?? workspace
  if (typeof workdir !== 'string' || !isWorkspaceReadTarget(workdir, workspace)) return 'ask-human'
  const command = argumentsRecord.command
  if (isReadOnlyPublicCurl(command)) return 'allow-auto'
  if (hasUnverifiableShellExecution(command)) return 'ask-human'
  const argv = simpleArgv(command)
  if (argv === undefined) {
    // Real shell syntax (pipes, quoting, redirection, expansion) can change the
    // command that actually runs, so it is never deterministically allowable.
    // A conservative raw-string scan still keeps hard-sensitive payloads
    // (secrets, network, privilege, destruction, backgrounding) with humans;
    // everything else is delegated to the model reviewer in the auto preset.
    return rawCommandIsSensitive(command) ? 'ask-human' : 'ask-review'
  }
  // These Bash builtins only resolve literal executable names; they do not
  // execute the command being discovered. Check the complete argv, never a
  // wrapper prefix: `command curl ...` must remain a human-approved action.
  if (((argv[0] === 'command' && argv[1] === '-v')
    || (argv[0] === 'type' && (argv[1] === '-p' || argv[1] === '-P')))
    && argv.length >= 3 && argv.length <= 10
    && argv.slice(2).every(name => /^[A-Za-z][A-Za-z0-9_.+-]{0,63}$/u.test(name))
    && !rawCommandBearsSecret(command)) return 'allow'
  // The simple argv path must not hide a visible nested network/destructive
  // command merely because the first executable is an unfamiliar wrapper.
  // Exact discovery and public GET/HEAD curl were admitted above.
  // npm's literal `exec` subcommand retains the existing ordinary package
  // operation policy; mask only that word, never the remaining payload.
  const scannedCommand = argv[0] === 'npm' && argv[1] === 'exec'
    ? command.replace(/^(\s*npm[ \t]+)exec(?=[ \t]|$)/u, '$1package-exec')
    : command
  if (rawCommandIsSensitive(scannedCommand) || isDeterministicallySensitive(argv, command)) return 'ask-human'
  const resolvedWorkdir = resolveTargetPath(workdir, workspace)
  const lsRisk = resolvedWorkdir === undefined
    ? (argv[0] === 'ls' ? 'ask-human' : undefined)
    : classifyLs(argv, resolvedWorkdir, workspace)
  if (lsRisk !== undefined) return lsRisk
  if (SAFE_EXACT_COMMANDS.some(expected => argvEquals(argv, expected))) return 'allow'
  return 'ask-review'
}

export function classifyToolRisk(input: Readonly<ToolRiskInput>): ToolRiskClassification {
  const argumentsRecord = asRecord(input.arguments)
  if (input.name === 'bash' && argumentsRecord !== undefined
    && Object.hasOwn(argumentsRecord, 'run_in_background')
    && argumentsRecord.run_in_background !== false) return 'ask-human'
  const escalation = nativeEscalation(argumentsRecord)
  if (escalation === 'valid') {
    return NATIVE_ESCALATION_TOOLS.has(input.name) ? 'defer-native-approval' : 'ask-human'
  }
  if (escalation === 'invalid') return 'ask-human'
  if (READ_ONLY_NETWORK_TOOLS.has(input.name) || input.name === 'ask_user_question') return 'allow'
  if (READ_ONLY_HOST_TOOLS.has(input.name)) {
    return argumentsRecord === undefined || Object.keys(argumentsRecord).length === 0 ? 'allow' : 'ask-review'
  }
  if (AUTO_ONLY_COORDINATION_TOOLS.has(input.name)) {
    return argumentsRecord !== undefined
      && hasOnlyKeys(argumentsRecord, new Set(['name']))
      && typeof argumentsRecord.name === 'string'
      && /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/u.test(argumentsRecord.name)
      ? 'allow-auto'
      : 'ask-human'
  }
  // `run_code` executes arbitrary worker code and is not an OS sandbox. Its
  // source cannot be reduced to the narrow argv grammar below, so auto review
  // must never grant it without a human decision.
  if (input.name === 'run_code') return 'ask-human'
  if (input.name === 'bash') return classifyBash(argumentsRecord, input.workspace)
  // PowerShell has materially different quoting, invocation and background
  // semantics. Until it has its own strict parser, never send it to the LLM
  // reviewer; native sandbox escalation above remains owned by the tool.
  if (input.name === 'pwsh') return 'ask-human'
  if (Object.hasOwn(READ_ARGUMENT_KEYS, input.name)) {
    return classifyReadTool(input.name, argumentsRecord, input.workspace)
  }
  if (WRITE_TOOLS.has(input.name)) {
    return hasWorkspaceContainedTarget(input.name, argumentsRecord, input.workspace) ? 'allow' : 'ask-human'
  }
  return 'ask-review'
}
