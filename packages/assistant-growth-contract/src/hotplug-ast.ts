/**
 * Defense-in-depth TypeScript AST static gate for Ray self-authored hotplug plugins.
 *
 * Honest boundary: AST static inspection + Ed25519 admission receipts + scoped Host Context APIs
 * are in-process defense-in-depth checks and do NOT constitute an unbypassable JavaScript sandbox
 * or replace process/OS isolation boundaries (Stage 1 `bwrap`/Seatbelt or `ctx.subprocess`/`ctx.shell`).
 */
import { createHash } from 'node:crypto'
import { builtinModules } from 'node:module'
import { posix } from 'node:path'
import type * as TsNamespace from 'typescript'
import { canonicalGrowthJson } from './canonical.js'
import {
  isProtectedHotplugHostService,
  isProtectedHotplugSpineOrKernelId,
  RAY_HOTPLUG_AST_GATE_VERSION,
  RAY_HOTPLUG_HOST_APIS,
  type RayHotplugDeclaredPermissions,
  type RayHotplugHostApi,
} from './hotplug-admission.js'

export interface RayHotplugAstSourceFile {
  readonly path: string
  readonly content: string
}

export type RayHotplugAstViolationCode =
  | 'RAY_AST_BANNED_MODULE'
  | 'RAY_AST_BANNED_FS_WRITE'
  | 'RAY_AST_DYNAMIC_IMPORT'
  | 'RAY_AST_DYNAMIC_REQUIRE'
  | 'RAY_AST_DYNAMIC_CODEGEN'
  | 'RAY_AST_BANNED_PROCESS_API'
  | 'RAY_AST_GLOBAL_ESCAPE'
  | 'RAY_SELF_ATTESTATION_REJECTED'
  | 'RAY_AST_SYNTAX_ERROR'
  | 'RAY_AST_UNDECLARED_HOST_API'

export interface RayHotplugAstViolation {
  readonly code: RayHotplugAstViolationCode
  readonly file: string
  readonly line: number
  readonly message: string
}

export interface RayHotplugAstInspectionResult {
  readonly ok: boolean
  readonly astGateVersion: typeof RAY_HOTPLUG_AST_GATE_VERSION
  readonly astGateDigest: string
  readonly observedHostApis: readonly RayHotplugHostApi[]
  readonly violations: readonly RayHotplugAstViolation[]
  readonly reason?: string
}

export const TIER_A_SAFE_PURE_BUILTINS: ReadonlySet<string> = new Set([
  'assert',
  'assert/strict',
  'async_hooks',
  'buffer',
  'console',
  'crypto',
  'diagnostics_channel',
  'events',
  'path',
  'path/posix',
  'path/win32',
  'perf_hooks',
  'punycode',
  'querystring',
  'readline',
  'readline/promises',
  'stream',
  'stream/consumers',
  'stream/promises',
  'stream/web',
  'string_decoder',
  'timers',
  'timers/promises',
  'tty',
  'url',
  'util',
  'util/types',
  'zlib',
])

export const TIER_B_READONLY_FS_BUILTINS: ReadonlySet<string> = new Set([
  'fs',
  'fs/promises',
])

export const FS_READ_ONLY_EXPORTS: ReadonlySet<string> = new Set([
  'readFileSync',
  'readdirSync',
  'existsSync',
  'statSync',
  'lstatSync',
  'readlinkSync',
  'realpathSync',
  'accessSync',
  'createReadStream',
  'constants',
])

export const FS_PROMISES_READ_ONLY_EXPORTS: ReadonlySet<string> = new Set([
  'readFile',
  'readdir',
  'stat',
  'lstat',
  'readlink',
  'realpath',
  'access',
])

export const TIER_C_BANNED_BUILTINS: ReadonlySet<string> = new Set([
  'child_process',
  'cluster',
  'dgram',
  'dns',
  'dns/promises',
  'domain',
  'http',
  'http2',
  'https',
  'inspector',
  'inspector/promises',
  'module',
  'net',
  'os',
  'process',
  'repl',
  'sea',
  'sqlite',
  'sys',
  'test',
  'tls',
  'trace_events',
  'v8',
  'vm',
  'wasi',
  'worker_threads',
])

const ALL_KNOWN_BUILTINS = new Set<string>([
  ...builtinModules.map(m => (m.startsWith('node:') ? m.slice(5) : m)),
  ...TIER_A_SAFE_PURE_BUILTINS,
  ...TIER_B_READONLY_FS_BUILTINS,
  ...TIER_C_BANNED_BUILTINS,
])

export function classifyBuiltinModuleSpecifier(specifier: string): 'tier-a' | 'tier-b-fs' | 'tier-b-fs-promises' | 'tier-c-banned' | 'non-builtin' {
  const trimmed = specifier.trim()
  if (trimmed === 'node') return 'tier-c-banned'
  const isNodePrefixed = trimmed.startsWith('node:')
  const bare = isNodePrefixed ? trimmed.slice('node:'.length) : trimmed
  if (bare === 'fs') return 'tier-b-fs'
  if (bare === 'fs/promises') return 'tier-b-fs-promises'
  if (TIER_A_SAFE_PURE_BUILTINS.has(bare)) return 'tier-a'
  if (TIER_C_BANNED_BUILTINS.has(bare)) return 'tier-c-banned'
  const rootSeg = bare.split('/')[0] ?? bare
  if (TIER_C_BANNED_BUILTINS.has(rootSeg) || ALL_KNOWN_BUILTINS.has(bare) || ALL_KNOWN_BUILTINS.has(rootSeg)) {
    return 'tier-c-banned'
  }
  if (isNodePrefixed) return 'tier-c-banned'
  return 'non-builtin'
}

export const VALID_NPM_MODULE_SPECIFIER_RE = /^(@[a-z0-9-~][a-z0-9-._~]*\/)?[a-z0-9-~][a-z0-9-._~]*(\/[^:]*)?$/u

export type HotplugModuleSpecifierValidation =
  | { readonly ok: true; readonly kind: 'relative' | 'tier-a' | 'tier-b-fs' | 'tier-b-fs-promises' | 'npm' }
  | { readonly ok: false; readonly code: 'RAY_AST_BANNED_MODULE'; readonly reason: string }

export function validateHotplugModuleSpecifier(
  specifier: string,
  containingFilePath?: string,
): HotplugModuleSpecifierValidation {
  const trimmed = specifier.trim()
  if (specifier !== trimmed || trimmed === '' || trimmed.includes('\0') || trimmed.includes('\\')) {
    return {
      ok: false,
      code: 'RAY_AST_BANNED_MODULE',
      reason: `Banned malformed module specifier "${specifier}" in Ray hotplug plugins`,
    }
  }

  if (isProtectedHotplugSpineOrKernelId(trimmed)) {
    return {
      ok: false,
      code: 'RAY_AST_BANNED_MODULE',
      reason: `Banned protected module import "${specifier}"`,
    }
  }

  if (trimmed === '.' || trimmed === '..' || trimmed.startsWith('./') || trimmed.startsWith('../')) {
    if (trimmed === '.' || trimmed === '..') {
      return {
        ok: false,
        code: 'RAY_AST_BANNED_MODULE',
        reason: `Relative module specifier "${specifier}" must target a file inside the plugin root`,
      }
    }
    if (trimmed.includes(':')) {
      return {
        ok: false,
        code: 'RAY_AST_BANNED_MODULE',
        reason: `Banned URL scheme or colon in relative module specifier "${specifier}"`,
      }
    }
    if (containingFilePath !== undefined) {
      const normFile = containingFilePath.replaceAll('\\', '/').replace(/^\.\//u, '')
      const dir = posix.dirname(normFile)
      const resolved = posix.normalize(dir === '.' ? trimmed : `${dir}/${trimmed}`)
      if (resolved === '..' || resolved.startsWith('../') || resolved.startsWith('/')) {
        return {
          ok: false,
          code: 'RAY_AST_BANNED_MODULE',
          reason: `Relative module specifier "${specifier}" escapes plugin root`,
        }
      }
    }
    return { ok: true, kind: 'relative' }
  }

  if (trimmed.startsWith('/') || /^[A-Za-z]:/u.test(trimmed)) {
    return {
      ok: false,
      code: 'RAY_AST_BANNED_MODULE',
      reason: `Absolute module path "${specifier}" is forbidden in Ray hotplug plugins`,
    }
  }

  const cls = classifyBuiltinModuleSpecifier(trimmed)
  if (cls === 'tier-c-banned') {
    return {
      ok: false,
      code: 'RAY_AST_BANNED_MODULE',
      reason: `Banned built-in module "${specifier}" is not allowed in Ray hotplug plugins`,
    }
  }
  if (cls === 'tier-a') return { ok: true, kind: 'tier-a' }
  if (cls === 'tier-b-fs') return { ok: true, kind: 'tier-b-fs' }
  if (cls === 'tier-b-fs-promises') return { ok: true, kind: 'tier-b-fs-promises' }

  if (
    trimmed.includes(':')
    || !VALID_NPM_MODULE_SPECIFIER_RE.test(trimmed)
    || trimmed.split('/').some(seg => seg === '..' || seg === '.')
  ) {
    return {
      ok: false,
      code: 'RAY_AST_BANNED_MODULE',
      reason: `Banned module specifier "${specifier}" (URL schemes, absolute paths, and non-package specifiers are forbidden)`,
    }
  }

  return { ok: true, kind: 'npm' }
}

const RUNTIME_SOURCE_EXT_RE = /\.(?:ts|tsx|mts|cts|js|mjs|cjs|jsx)$/iu
const HOST_API_SET = new Set<string>(RAY_HOTPLUG_HOST_APIS)
const GLOBAL_OBJECT_NAMES = new Set(['globalThis', 'global', 'window', 'self'])
const CODEGEN_GLOBAL_NAMES = new Set([
  'eval',
  'Function',
  'AsyncFunction',
  'GeneratorFunction',
  'AsyncGeneratorFunction',
])
const SAFE_PROCESS_PROPS = new Set([
  'platform',
  'arch',
  'version',
  'versions',
  'pid',
  'ppid',
  'cwd',
  'hrtime',
  'uptime',
])
const BANNED_GLOBAL_COMPUTED_KEYS = new Set([
  ...CODEGEN_GLOBAL_NAMES,
  ...GLOBAL_OBJECT_NAMES,
  'Reflect',
  'process',
  'require',
  'env',
  'getBuiltinModule',
  'binding',
  '_linkedBinding',
  'dlopen',
  'mainModule',
  'constructor',
  '__proto__',
  'prepareStackTrace',
  'createRequire',
])
const SELF_ATTEST_EXPORTS = new Set(['verifyTrial', 'verifyLive'])
const BANNED_OBJECT_REFLECT_METHODS = new Set([
  'getOwnPropertyDescriptor',
  'getOwnPropertyDescriptors',
  'setPrototypeOf',
])

function scriptKindForPath(ts: typeof TsNamespace, filePath: string): TsNamespace.ScriptKind {
  const lower = filePath.toLowerCase()
  if (lower.endsWith('.tsx')) return ts.ScriptKind.TSX
  if (lower.endsWith('.jsx')) return ts.ScriptKind.JSX
  if (lower.endsWith('.ts') || lower.endsWith('.mts') || lower.endsWith('.cts')) return ts.ScriptKind.TS
  return ts.ScriptKind.JS
}

function unwrapParensAndCasts(ts: typeof TsNamespace, expr: TsNamespace.Expression): TsNamespace.Expression {
  let cur: TsNamespace.Expression = expr
  for (;;) {
    if (ts.isParenthesizedExpression(cur)) {
      cur = cur.expression
      continue
    }
    if (ts.isAsExpression(cur) || ts.isTypeAssertionExpression(cur) || ts.isNonNullExpression(cur) || ts.isSatisfiesExpression(cur)) {
      cur = cur.expression
      continue
    }
    if (ts.isBinaryExpression(cur) && cur.operatorToken.kind === ts.SyntaxKind.CommaToken) {
      cur = cur.right
      continue
    }
    return cur
  }
}

const BUILTIN_CALLABLE_IDENTIFIERS = new Set([
  'Object',
  'Array',
  'String',
  'Number',
  'Boolean',
  'Promise',
  'Symbol',
  'RegExp',
  'Date',
  'Error',
  'TypeError',
  'RangeError',
  'SyntaxError',
  'ReferenceError',
  'Map',
  'Set',
  'WeakMap',
  'WeakSet',
  'Proxy',
  'parseInt',
  'parseFloat',
  'isNaN',
  'isFinite',
  'encodeURIComponent',
  'decodeURIComponent',
  'encodeURI',
  'decodeURI',
  'structuredClone',
  'setTimeout',
  'setInterval',
  'clearTimeout',
  'clearInterval',
  'queueMicrotask',
])

const STATIC_FOLD_MAX_DEPTH = 16
const STATIC_FOLD_MAX_ARRAY_LEN = 256
const STATIC_FOLD_MAX_STR_LEN = 4096

function resolveConstBindingInitializer(
  ts: typeof TsNamespace,
  ident: TsNamespace.Identifier,
): TsNamespace.Expression | undefined {
  const name = ident.text
  let cur: TsNamespace.Node | undefined = ident.parent
  while (cur) {
    if (ts.isParameter(cur) && bindingPatternDeclaresName(ts, cur.name, name)) {
      return undefined
    }
    if (ts.isCatchClause(cur) && cur.variableDeclaration && bindingPatternDeclaresName(ts, cur.variableDeclaration.name, name)) {
      return undefined
    }
    if (
      ts.isFunctionDeclaration(cur)
      || ts.isFunctionExpression(cur)
      || ts.isArrowFunction(cur)
      || ts.isMethodDeclaration(cur)
      || ts.isConstructorDeclaration(cur)
      || ts.isGetAccessorDeclaration(cur)
      || ts.isSetAccessorDeclaration(cur)
    ) {
      for (const param of cur.parameters) {
        if (bindingPatternDeclaresName(ts, param.name, name)) return undefined
      }
      if ((ts.isFunctionDeclaration(cur) || ts.isFunctionExpression(cur)) && cur.name?.text === name) {
        return undefined
      }
    }
    if (ts.isBlock(cur) || ts.isSourceFile(cur) || ts.isModuleBlock(cur) || ts.isCaseClause(cur) || ts.isDefaultClause(cur)) {
      for (const stmt of cur.statements) {
        if (ts.isFunctionDeclaration(stmt) && stmt.name?.text === name) return undefined
        if (ts.isClassDeclaration(stmt) && stmt.name?.text === name) return undefined
        if (ts.isImportDeclaration(stmt) && stmt.importClause) {
          if (stmt.importClause.name?.text === name) return undefined
          const nb = stmt.importClause.namedBindings
          if (nb && ts.isNamespaceImport(nb) && nb.name.text === name) return undefined
          if (nb && ts.isNamedImports(nb) && nb.elements.some(e => e.name.text === name)) return undefined
        }
        if (ts.isVariableStatement(stmt)) {
          const isConst = (stmt.declarationList.flags & ts.NodeFlags.Const) !== 0
          for (const decl of stmt.declarationList.declarations) {
            if (bindingPatternDeclaresName(ts, decl.name, name)) {
              if (isConst && ts.isIdentifier(decl.name) && decl.initializer !== undefined) {
                return decl.initializer
              }
              return undefined
            }
          }
        }
      }
    }
    if ((ts.isForStatement(cur) || ts.isForInStatement(cur) || ts.isForOfStatement(cur)) && cur.initializer && ts.isVariableDeclarationList(cur.initializer)) {
      for (const decl of cur.initializer.declarations) {
        if (bindingPatternDeclaresName(ts, decl.name, name)) return undefined
      }
    }
    cur = cur.parent
  }
  return undefined
}

function staticNumberLiteral(ts: typeof TsNamespace, expr: TsNamespace.Expression, depth = 0): number | undefined {
  if (depth > 8) return undefined
  const unwrapped = unwrapParensAndCasts(ts, expr)
  if (ts.isNumericLiteral(unwrapped)) {
    const val = Number(unwrapped.text)
    return Number.isFinite(val) ? val : undefined
  }
  if (ts.isPrefixUnaryExpression(unwrapped)) {
    const inner = staticNumberLiteral(ts, unwrapped.operand, depth + 1)
    if (inner === undefined) return undefined
    if (unwrapped.operator === ts.SyntaxKind.MinusToken) return -inner
    if (unwrapped.operator === ts.SyntaxKind.PlusToken) return inner
  }
  return undefined
}

function staticStringArrayLiteral(
  ts: typeof TsNamespace,
  expr: TsNamespace.Expression,
  depth = 0,
  visited = new Set<TsNamespace.Node>(),
): string[] | undefined {
  if (depth > STATIC_FOLD_MAX_DEPTH) return undefined
  const unwrapped = unwrapParensAndCasts(ts, expr)
  if (ts.isArrayLiteralExpression(unwrapped)) {
    if (unwrapped.elements.length > STATIC_FOLD_MAX_ARRAY_LEN) return undefined
    const out: string[] = []
    for (const el of unwrapped.elements) {
      if (ts.isSpreadElement(el)) {
        const subArr = staticStringArrayLiteral(ts, el.expression, depth + 1, visited)
        if (subArr !== undefined) {
          out.push(...subArr)
        } else {
          const subStr = staticStringLiteral(ts, el.expression, depth + 1, true, visited)
          if (subStr === undefined) return undefined
          out.push(...subStr)
        }
      } else if (ts.isExpression(el)) {
        const val = staticStringLiteral(ts, el, depth + 1, true, visited)
        if (val === undefined) return undefined
        out.push(val)
      } else {
        return undefined
      }
      if (out.length > STATIC_FOLD_MAX_ARRAY_LEN) return undefined
    }
    return out
  }
  if (ts.isCallExpression(unwrapped)) {
    const callee = unwrapParensAndCasts(ts, unwrapped.expression)
    if (ts.isPropertyAccessExpression(callee) || ts.isElementAccessExpression(callee)) {
      const method = ts.isPropertyAccessExpression(callee)
        ? callee.name.text
        : staticStringLiteral(ts, callee.argumentExpression, depth + 1, true, visited)
      if (method === undefined) return undefined
      const baseArr = staticStringArrayLiteral(ts, callee.expression, depth + 1, visited)
      if (baseArr === undefined) return undefined
      const args = unwrapped.arguments ?? []
      if (method === 'concat') {
        const res = [...baseArr]
        for (const arg of args) {
          if (ts.isSpreadElement(arg)) return undefined
          const arrArg = staticStringArrayLiteral(ts, arg, depth + 1, visited)
          if (arrArg !== undefined) {
            res.push(...arrArg)
          } else {
            const strArg = staticStringLiteral(ts, arg, depth + 1, true, visited)
            if (strArg === undefined) return undefined
            res.push(strArg)
          }
          if (res.length > STATIC_FOLD_MAX_ARRAY_LEN) return undefined
        }
        return res
      }
      if (method === 'slice' && args.length <= 2) {
        const start = args[0] !== undefined ? staticNumberLiteral(ts, args[0], depth + 1) : undefined
        const end = args[1] !== undefined ? staticNumberLiteral(ts, args[1], depth + 1) : undefined
        if ((args[0] !== undefined && start === undefined) || (args[1] !== undefined && end === undefined)) {
          return undefined
        }
        return baseArr.slice(start, end)
      }
      if (method === 'reverse' && args.length === 0) {
        return [...baseArr].reverse()
      }
    }
  }
  return undefined
}

function staticStringLiteral(
  ts: typeof TsNamespace,
  expr: TsNamespace.Expression,
  depth = 0,
  foldBindingsAndArrays = false,
  visited = new Set<TsNamespace.Node>(),
): string | undefined {
  if (depth > STATIC_FOLD_MAX_DEPTH) return undefined
  const unwrapped = unwrapParensAndCasts(ts, expr)
  if (ts.isStringLiteral(unwrapped) || ts.isNoSubstitutionTemplateLiteral(unwrapped)) {
    return unwrapped.text
  }
  if (ts.isBinaryExpression(unwrapped) && unwrapped.operatorToken.kind === ts.SyntaxKind.PlusToken) {
    const left = staticStringLiteral(ts, unwrapped.left, depth + 1, foldBindingsAndArrays, visited)
    if (left === undefined) return undefined
    const right = staticStringLiteral(ts, unwrapped.right, depth + 1, foldBindingsAndArrays, visited)
    if (right === undefined) return undefined
    const combined = left + right
    return combined.length <= STATIC_FOLD_MAX_STR_LEN ? combined : undefined
  }
  if (ts.isTemplateExpression(unwrapped)) {
    let acc = unwrapped.head.text
    for (const span of unwrapped.templateSpans) {
      const val = staticStringLiteral(ts, span.expression, depth + 1, foldBindingsAndArrays, visited)
      if (val === undefined) return undefined
      acc += val + span.literal.text
      if (acc.length > STATIC_FOLD_MAX_STR_LEN) return undefined
    }
    return acc
  }
  if (!foldBindingsAndArrays) {
    return undefined
  }
  if (ts.isIdentifier(unwrapped)) {
    const init = resolveConstBindingInitializer(ts, unwrapped)
    if (init === undefined || visited.has(init)) return undefined
    visited.add(init)
    try {
      return staticStringLiteral(ts, init, depth + 1, true, visited)
    } finally {
      visited.delete(init)
    }
  }
  if (ts.isCallExpression(unwrapped)) {
    const callee = unwrapParensAndCasts(ts, unwrapped.expression)
    if (ts.isPropertyAccessExpression(callee) || ts.isElementAccessExpression(callee)) {
      const method = ts.isPropertyAccessExpression(callee)
        ? callee.name.text
        : staticStringLiteral(ts, callee.argumentExpression, depth + 1, true, visited)
      if (method === undefined) return undefined
      const args = unwrapped.arguments ?? []
      if (method === 'join' && args.length <= 1) {
        const arr = staticStringArrayLiteral(ts, callee.expression, depth + 1, visited)
        if (arr === undefined) return undefined
        let sep = ','
        if (args.length === 1) {
          const arg0 = unwrapParensAndCasts(ts, args[0]!)
          if (ts.isIdentifier(arg0) && arg0.text === 'undefined') {
            sep = ','
          } else {
            const foldedSep = staticStringLiteral(ts, args[0]!, depth + 1, true, visited)
            if (foldedSep === undefined) return undefined
            sep = foldedSep
          }
        }
        const joined = arr.join(sep)
        return joined.length <= STATIC_FOLD_MAX_STR_LEN ? joined : undefined
      }
      const baseStr = staticStringLiteral(ts, callee.expression, depth + 1, true, visited)
      if (baseStr !== undefined) {
        if (method === 'concat') {
          let acc = baseStr
          for (const arg of args) {
            if (ts.isSpreadElement(arg)) return undefined
            const s = staticStringLiteral(ts, arg, depth + 1, true, visited)
            if (s === undefined) return undefined
            acc += s
            if (acc.length > STATIC_FOLD_MAX_STR_LEN) return undefined
          }
          return acc
        }
        if (method === 'slice' && args.length <= 2) {
          const start = args[0] !== undefined ? staticNumberLiteral(ts, args[0], depth + 1) : undefined
          const end = args[1] !== undefined ? staticNumberLiteral(ts, args[1], depth + 1) : undefined
          if ((args[0] !== undefined && start === undefined) || (args[1] !== undefined && end === undefined)) {
            return undefined
          }
          return baseStr.slice(start, end)
        }
        if ((method === 'trim' || method === 'toLowerCase' || method === 'toUpperCase') && args.length === 0) {
          return baseStr[method]()
        }
      }
    }
  }
  return undefined
}

function isCallableTypeNode(ts: typeof TsNamespace, typeNode: TsNamespace.TypeNode | undefined): boolean {
  if (!typeNode) return false
  if (ts.isParenthesizedTypeNode(typeNode)) return isCallableTypeNode(ts, typeNode.type)
  if (ts.isFunctionTypeNode(typeNode) || ts.isConstructorTypeNode(typeNode)) return true
  if (ts.isTypeReferenceNode(typeNode) && ts.isIdentifier(typeNode.typeName) && typeNode.typeName.text === 'Function') {
    return true
  }
  return false
}

function isAssignedCallableInBlock(ts: typeof TsNamespace, block: TsNamespace.Node, name: string, visitedIdents: Set<TsNamespace.Node>): boolean {
  let found = false
  const scan = (n: TsNamespace.Node): void => {
    if (found) return
    if (
      ts.isBinaryExpression(n)
      && n.operatorToken.kind === ts.SyntaxKind.EqualsToken
      && ts.isIdentifier(unwrapParensAndCasts(ts, n.left))
      && (unwrapParensAndCasts(ts, n.left) as TsNamespace.Identifier).text === name
      && isCallableOrPrototypeExpression(ts, n.right, visitedIdents)
    ) {
      found = true
      return
    }
    ts.forEachChild(n, scan)
  }
  scan(block)
  return found
}

function isBindingDeclCallable(
  ts: typeof TsNamespace,
  pattern: TsNamespace.BindingName,
  initializer: TsNamespace.Expression | undefined,
  targetName: string,
  visitedIdents: Set<TsNamespace.Node>,
): boolean {
  if (ts.isIdentifier(pattern)) {
    return pattern.text === targetName && initializer !== undefined && isCallableOrPrototypeExpression(ts, initializer, visitedIdents)
  }
  if (ts.isObjectBindingPattern(pattern)) {
    for (const el of pattern.elements) {
      if (!bindingPatternDeclaresName(ts, el.name, targetName)) continue
      if (el.initializer !== undefined && isBindingDeclCallable(ts, el.name, el.initializer, targetName, visitedIdents)) {
        return true
      }
      if (initializer === undefined) return false
      const init = unwrapParensAndCasts(ts, initializer)
      if (ts.isConditionalExpression(init)) {
        return isBindingDeclCallable(ts, pattern, init.whenTrue, targetName, visitedIdents)
          || isBindingDeclCallable(ts, pattern, init.whenFalse, targetName, visitedIdents)
      }
      if (
        ts.isBinaryExpression(init)
        && (
          init.operatorToken.kind === ts.SyntaxKind.BarBarToken
          || init.operatorToken.kind === ts.SyntaxKind.AmpersandAmpersandToken
          || init.operatorToken.kind === ts.SyntaxKind.QuestionQuestionToken
        )
      ) {
        return isBindingDeclCallable(ts, pattern, init.left, targetName, visitedIdents)
          || isBindingDeclCallable(ts, pattern, init.right, targetName, visitedIdents)
      }
      if (ts.isIdentifier(init)) {
        const resolved = resolveConstBindingInitializer(ts, init)
        if (resolved !== undefined && !visitedIdents.has(resolved)) {
          visitedIdents.add(resolved)
          try {
            return isBindingDeclCallable(ts, pattern, resolved, targetName, visitedIdents)
          } finally {
            visitedIdents.delete(resolved)
          }
        }
        return false
      }
      if (el.dotDotDotToken) return false
      const propKey = el.propertyName
        ? staticPropertyNameText(ts, el.propertyName)
        : (ts.isIdentifier(el.name) ? el.name.text : undefined)
      if (ts.isObjectLiteralExpression(init)) {
        for (const p of init.properties) {
          if (ts.isSpreadAssignment(p)) {
            if (isBindingDeclCallable(ts, pattern, p.expression, targetName, visitedIdents)) return true
            continue
          }
          if (ts.isPropertyAssignment(p)) {
            const pKey = staticPropertyNameText(ts, p.name)
            if (propKey === undefined || pKey === undefined || pKey === propKey) {
              if (isBindingDeclCallable(ts, el.name, p.initializer, targetName, visitedIdents)) return true
            }
          } else if (ts.isMethodDeclaration(p)) {
            const pKey = staticPropertyNameText(ts, p.name)
            if ((propKey === undefined || pKey === undefined || pKey === propKey) && ts.isIdentifier(el.name)) {
              return true
            }
          } else if (ts.isShorthandPropertyAssignment(p)) {
            const pKey = staticPropertyNameText(ts, p.name)
            if (propKey === undefined || pKey === propKey) {
              if (isBindingDeclCallable(ts, el.name, p.name, targetName, visitedIdents)) return true
            }
          }
        }
        return false
      }
      if (ts.isIdentifier(el.name) && (propKey === 'bind' || propKey === 'call' || propKey === 'apply')) {
        return isCallableOrPrototypeExpression(ts, init, visitedIdents)
      }
      return false
    }
    return false
  }
  if (ts.isArrayBindingPattern(pattern)) {
    for (let idx = 0; idx < pattern.elements.length; idx += 1) {
      const el = pattern.elements[idx]!
      if (!ts.isBindingElement(el) || !bindingPatternDeclaresName(ts, el.name, targetName)) continue
      if (el.initializer !== undefined && isBindingDeclCallable(ts, el.name, el.initializer, targetName, visitedIdents)) {
        return true
      }
      if (initializer === undefined) return false
      const init = unwrapParensAndCasts(ts, initializer)
      if (ts.isConditionalExpression(init)) {
        return isBindingDeclCallable(ts, pattern, init.whenTrue, targetName, visitedIdents)
          || isBindingDeclCallable(ts, pattern, init.whenFalse, targetName, visitedIdents)
      }
      if (
        ts.isBinaryExpression(init)
        && (
          init.operatorToken.kind === ts.SyntaxKind.BarBarToken
          || init.operatorToken.kind === ts.SyntaxKind.AmpersandAmpersandToken
          || init.operatorToken.kind === ts.SyntaxKind.QuestionQuestionToken
        )
      ) {
        return isBindingDeclCallable(ts, pattern, init.left, targetName, visitedIdents)
          || isBindingDeclCallable(ts, pattern, init.right, targetName, visitedIdents)
      }
      if (ts.isIdentifier(init)) {
        const resolved = resolveConstBindingInitializer(ts, init)
        if (resolved !== undefined && !visitedIdents.has(resolved)) {
          visitedIdents.add(resolved)
          try {
            return isBindingDeclCallable(ts, pattern, resolved, targetName, visitedIdents)
          } finally {
            visitedIdents.delete(resolved)
          }
        }
        return false
      }
      if (el.dotDotDotToken) return false
      if (ts.isArrayLiteralExpression(init)) {
        const hasPriorSpread = init.elements.slice(0, idx + 1).some(e => ts.isSpreadElement(e))
        if (!hasPriorSpread) {
          const rhsEl = init.elements[idx]
          return rhsEl !== undefined && ts.isExpression(rhsEl) && isBindingDeclCallable(ts, el.name, rhsEl, targetName, visitedIdents)
        }
        for (const rhsEl of init.elements) {
          if (ts.isSpreadElement(rhsEl)) {
            if (isBindingDeclCallable(ts, pattern, rhsEl.expression, targetName, visitedIdents)) return true
          } else if (ts.isExpression(rhsEl) && isBindingDeclCallable(ts, el.name, rhsEl, targetName, visitedIdents)) {
            return true
          }
        }
        return false
      }
      return false
    }
    return false
  }
  return false
}

function isCallableIdentifier(
  ts: typeof TsNamespace,
  ident: TsNamespace.Identifier,
  visitedIdents: Set<TsNamespace.Node>,
): boolean {
  if (visitedIdents.has(ident)) return false
  visitedIdents.add(ident)
  try {
    const name = ident.text
    let cur: TsNamespace.Node | undefined = ident.parent
    while (cur) {
      if (ts.isParameter(cur) && bindingPatternDeclaresName(ts, cur.name, name)) {
        if (ts.isIdentifier(cur.name)) return isCallableTypeNode(ts, cur.type)
        return isBindingDeclCallable(ts, cur.name, cur.initializer, name, visitedIdents)
      }
      if (ts.isCatchClause(cur) && cur.variableDeclaration && bindingPatternDeclaresName(ts, cur.variableDeclaration.name, name)) {
        return false
      }
      if (
        ts.isFunctionDeclaration(cur)
        || ts.isFunctionExpression(cur)
        || ts.isArrowFunction(cur)
        || ts.isMethodDeclaration(cur)
        || ts.isConstructorDeclaration(cur)
        || ts.isGetAccessorDeclaration(cur)
        || ts.isSetAccessorDeclaration(cur)
      ) {
        for (const param of cur.parameters) {
          if (bindingPatternDeclaresName(ts, param.name, name)) {
            if (ts.isIdentifier(param.name)) return isCallableTypeNode(ts, param.type)
            return isBindingDeclCallable(ts, param.name, param.initializer, name, visitedIdents)
          }
        }
        if ((ts.isFunctionDeclaration(cur) || ts.isFunctionExpression(cur)) && cur.name?.text === name) {
          return true
        }
      }
      if (ts.isBlock(cur) || ts.isSourceFile(cur) || ts.isModuleBlock(cur) || ts.isCaseClause(cur) || ts.isDefaultClause(cur)) {
        for (const stmt of cur.statements) {
          if (ts.isFunctionDeclaration(stmt) && stmt.name?.text === name) return true
          if (ts.isClassDeclaration(stmt) && stmt.name?.text === name) return true
          if (ts.isImportDeclaration(stmt) && stmt.importClause) {
            if (stmt.importClause.name?.text === name) return false
            const nb = stmt.importClause.namedBindings
            if (nb && ts.isNamespaceImport(nb) && nb.name.text === name) return false
            if (nb && ts.isNamedImports(nb) && nb.elements.some(e => e.name.text === name)) return false
          }
          if (ts.isVariableStatement(stmt)) {
            for (const decl of stmt.declarationList.declarations) {
              if (bindingPatternDeclaresName(ts, decl.name, name)) {
                if (ts.isIdentifier(decl.name)) {
                  if (isCallableTypeNode(ts, decl.type)) return true
                  if (decl.initializer && isCallableOrPrototypeExpression(ts, decl.initializer, visitedIdents)) return true
                  if (!decl.initializer && isAssignedCallableInBlock(ts, cur, name, visitedIdents)) return true
                  return false
                }
                return isBindingDeclCallable(ts, decl.name, decl.initializer, name, visitedIdents)
              }
            }
          }
        }
      }
      if ((ts.isForStatement(cur) || ts.isForInStatement(cur) || ts.isForOfStatement(cur)) && cur.initializer && ts.isVariableDeclarationList(cur.initializer)) {
        for (const decl of cur.initializer.declarations) {
          if (bindingPatternDeclaresName(ts, decl.name, name)) return false
        }
      }
      cur = cur.parent
    }
    return BUILTIN_CALLABLE_IDENTIFIERS.has(name)
  } finally {
    visitedIdents.delete(ident)
  }
}

const OBJECT_PROTOTYPE_METHOD_NAMES = new Set([
  'toString',
  'valueOf',
  'hasOwnProperty',
  'isPrototypeOf',
  'propertyIsEnumerable',
  'toLocaleString',
])
const BUILTIN_NEW_NON_CALLABLE_PROPS = new Set([
  'length',
  'size',
  'message',
  'name',
  'stack',
  'cause',
  'source',
  'flags',
  'global',
  'ignoreCase',
  'multiline',
  'dotAll',
  'unicode',
  'unicodeSets',
  'sticky',
  'lastIndex',
  'byteLength',
  'byteOffset',
  'buffer',
  'signal',
  'aborted',
  'href',
  'origin',
  'protocol',
  'username',
  'password',
  'host',
  'hostname',
  'port',
  'pathname',
  'search',
  'searchParams',
  'hash',
])
const REGEXP_NON_CALLABLE_PROPS = new Set([
  'source',
  'flags',
  'global',
  'ignoreCase',
  'multiline',
  'dotAll',
  'unicode',
  'unicodeSets',
  'sticky',
  'lastIndex',
])
const PROMISE_STATIC_METHODS = new Set(['resolve', 'reject', 'all', 'race', 'allSettled', 'any', 'withResolvers'])
const PROMISE_INSTANCE_METHODS = new Set(['then', 'catch', 'finally'])
const STRING_RETURNING_METHODS = new Set([
  'trim',
  'trimStart',
  'trimEnd',
  'trimLeft',
  'trimRight',
  'slice',
  'substring',
  'substr',
  'toLowerCase',
  'toUpperCase',
  'toLocaleLowerCase',
  'toLocaleUpperCase',
  'concat',
  'replace',
  'replaceAll',
  'padStart',
  'padEnd',
  'repeat',
  'normalize',
  'join',
  'toFixed',
  'toExponential',
  'toPrecision',
])
const ARRAY_RETURNING_METHODS = new Set([
  'map',
  'filter',
  'slice',
  'concat',
  'flat',
  'flatMap',
  'reverse',
  'sort',
  'toReversed',
  'toSorted',
  'toSpliced',
  'with',
  'split',
])
const CTX_METHOD_NAMES = new Set(['get', 'inject', 'provide', 'on', 'once', 'effect', 'plugin', 'set', 'dispose'])

function classifyCallReturnType(
  ts: typeof TsNamespace,
  callExpr: TsNamespace.CallExpression,
): 'promise' | 'string' | 'array' | 'number' | 'regexp' | undefined {
  const callee = unwrapParensAndCasts(ts, callExpr.expression)
  if (ts.isIdentifier(callee)) {
    if (callee.text === 'String' || callee.text === 'decodeURIComponent' || callee.text === 'encodeURIComponent' || callee.text === 'decodeURI' || callee.text === 'encodeURI') {
      return 'string'
    }
    if (callee.text === 'Number' || callee.text === 'parseInt' || callee.text === 'parseFloat') return 'number'
    if (callee.text === 'Array') return 'array'
    if (callee.text === 'RegExp') return 'regexp'
    return undefined
  }
  if (ts.isPropertyAccessExpression(callee) || ts.isElementAccessExpression(callee)) {
    const base = unwrapParensAndCasts(ts, callee.expression)
    const prop = ts.isPropertyAccessExpression(callee)
      ? callee.name.text
      : staticStringLiteral(ts, callee.argumentExpression, 0, true)
    if (prop === undefined) return undefined
    if (ts.isIdentifier(base)) {
      if (base.text === 'Promise' && PROMISE_STATIC_METHODS.has(prop)) return 'promise'
      if (base.text === 'Array' && (prop === 'from' || prop === 'of')) return 'array'
      if (base.text === 'Object' && (prop === 'keys' || prop === 'values' || prop === 'entries')) return 'array'
      if (base.text === 'JSON' && prop === 'stringify') return 'string'
      if (base.text === 'Math') return 'number'
    }
    if (PROMISE_INSTANCE_METHODS.has(prop)) return 'promise'
    if (STRING_RETURNING_METHODS.has(prop)) return 'string'
    if (ARRAY_RETURNING_METHODS.has(prop)) return 'array'
  }
  return undefined
}

function isNumericOrBooleanLiteral(ts: typeof TsNamespace, expr: TsNamespace.Expression): boolean {
  if (
    ts.isNumericLiteral(expr)
    || ts.isBigIntLiteral(expr)
    || expr.kind === ts.SyntaxKind.TrueKeyword
    || expr.kind === ts.SyntaxKind.FalseKeyword
  ) {
    return true
  }
  if (ts.isPrefixUnaryExpression(expr)) {
    return ts.isNumericLiteral(expr.operand) || ts.isBigIntLiteral(expr.operand)
  }
  return false
}

function isCallableOrPrototypeExpression(
  ts: typeof TsNamespace,
  expr: TsNamespace.Expression,
  visitedIdents = new Set<TsNamespace.Node>(),
): boolean {
  const unwrapped = unwrapParensAndCasts(ts, expr)
  if (visitedIdents.has(unwrapped)) return false
  if (ts.isArrowFunction(unwrapped) || ts.isFunctionExpression(unwrapped) || ts.isClassExpression(unwrapped)) {
    return true
  }
  if (ts.isMetaProperty(unwrapped)) {
    return true
  }
  if (ts.isConditionalExpression(unwrapped)) {
    return isCallableOrPrototypeExpression(ts, unwrapped.whenTrue, visitedIdents)
      || isCallableOrPrototypeExpression(ts, unwrapped.whenFalse, visitedIdents)
  }
  if (ts.isBinaryExpression(unwrapped)) {
    const op = unwrapped.operatorToken.kind
    if (
      op === ts.SyntaxKind.BarBarToken
      || op === ts.SyntaxKind.AmpersandAmpersandToken
      || op === ts.SyntaxKind.QuestionQuestionToken
      || op === ts.SyntaxKind.BarBarEqualsToken
      || op === ts.SyntaxKind.AmpersandAmpersandEqualsToken
      || op === ts.SyntaxKind.QuestionQuestionEqualsToken
    ) {
      return isCallableOrPrototypeExpression(ts, unwrapped.left, visitedIdents)
        || isCallableOrPrototypeExpression(ts, unwrapped.right, visitedIdents)
    }
    if (op === ts.SyntaxKind.EqualsToken) {
      return isCallableOrPrototypeExpression(ts, unwrapped.right, visitedIdents)
    }
  }
  if (ts.isCallExpression(unwrapped)) {
    const callee = unwrapParensAndCasts(ts, unwrapped.expression)
    if (ts.isPropertyAccessExpression(callee) || ts.isElementAccessExpression(callee)) {
      const calleeBase = unwrapParensAndCasts(ts, callee.expression)
      const calleeProp = ts.isPropertyAccessExpression(callee)
        ? callee.name.text
        : staticStringLiteral(ts, callee.argumentExpression, 0, true)
      if (ts.isIdentifier(calleeBase) && (calleeBase.text === 'Object' || calleeBase.text === 'Reflect') && calleeProp === 'getPrototypeOf') {
        return true
      }
      if (calleeProp === 'bind' && isCallableOrPrototypeExpression(ts, calleeBase, visitedIdents)) {
        return true
      }
    }
    return false
  }
  if (ts.isPropertyAccessExpression(unwrapped) || ts.isElementAccessExpression(unwrapped)) {
    const prop = ts.isPropertyAccessExpression(unwrapped)
      ? unwrapped.name.text
      : staticStringLiteral(ts, unwrapped.argumentExpression, 0, true)
    if (prop === 'prototype') return true
    if (prop !== undefined && OBJECT_PROTOTYPE_METHOD_NAMES.has(prop)) {
      return true
    }
    const inner = unwrapParensAndCasts(ts, unwrapped.expression)
    if (isCtxExpression(ts, inner) && prop !== undefined && CTX_METHOD_NAMES.has(prop)) {
      return true
    }
    const pushedInnerIdents: TsNamespace.Identifier[] = []
    let targetContainer: TsNamespace.Expression = inner
    while (ts.isIdentifier(targetContainer) && !visitedIdents.has(targetContainer)) {
      const init = resolveConstBindingInitializer(ts, targetContainer)
      if (init === undefined) break
      visitedIdents.add(targetContainer)
      pushedInnerIdents.push(targetContainer)
      targetContainer = unwrapParensAndCasts(ts, init)
    }
    try {
      if (ts.isArrayLiteralExpression(targetContainer)) {
        if (prop === 'length') return false
        if (prop !== undefined && /^\d+$/u.test(prop)) {
          const el = targetContainer.elements[Number(prop)]
          return el !== undefined && ts.isExpression(el) ? isCallableOrPrototypeExpression(ts, el, visitedIdents) : false
        }
        if (ts.isElementAccessExpression(unwrapped) && prop === undefined) {
          const numIdx = staticNumberLiteral(ts, unwrapped.argumentExpression)
          if (numIdx !== undefined && Number.isInteger(numIdx) && numIdx >= 0) {
            const el = targetContainer.elements[numIdx]
            return el !== undefined && ts.isExpression(el) ? isCallableOrPrototypeExpression(ts, el, visitedIdents) : false
          }
          return targetContainer.elements.some(el => ts.isSpreadElement(el) || (ts.isExpression(el) && isCallableOrPrototypeExpression(ts, el, visitedIdents)))
        }
        return true
      }
      if (ts.isObjectLiteralExpression(targetContainer)) {
        if (prop !== undefined) {
          for (const p of targetContainer.properties) {
            if ((ts.isPropertyAssignment(p) || ts.isMethodDeclaration(p)) && p.name && staticPropertyNameText(ts, p.name) === prop) {
              if (ts.isMethodDeclaration(p) || isCallableOrPrototypeExpression(ts, p.initializer, visitedIdents)) {
                return true
              }
            } else if (ts.isShorthandPropertyAssignment(p) && staticPropertyNameText(ts, p.name) === prop) {
              if (isCallableIdentifier(ts, p.name, visitedIdents)) {
                return true
              }
            }
          }
        }
      }
      if (ts.isStringLiteral(targetContainer) || ts.isNoSubstitutionTemplateLiteral(targetContainer) || ts.isTemplateExpression(targetContainer)) {
        if (prop === undefined || (!/^\d+$/u.test(prop) && prop !== 'length')) {
          return true
        }
      }
      if (isNumericOrBooleanLiteral(ts, targetContainer)) {
        return true
      }
      if (ts.isRegularExpressionLiteral(targetContainer)) {
        if (prop === undefined || !REGEXP_NON_CALLABLE_PROPS.has(prop)) {
          return true
        }
      }
      if (ts.isNewExpression(targetContainer)) {
        const ctor = unwrapParensAndCasts(ts, targetContainer.expression)
        if (ts.isIdentifier(ctor) && BUILTIN_CALLABLE_IDENTIFIERS.has(ctor.text)) {
          if (prop === undefined || !BUILTIN_NEW_NON_CALLABLE_PROPS.has(prop)) {
            return true
          }
        }
      }
      if (ts.isCallExpression(targetContainer)) {
        const callRet = classifyCallReturnType(ts, targetContainer)
        if (callRet === 'promise') {
          if (prop === undefined || PROMISE_INSTANCE_METHODS.has(prop)) return true
        } else if (callRet === 'string') {
          if (prop === undefined || (!/^\d+$/u.test(prop) && prop !== 'length')) return true
        } else if (callRet === 'array') {
          if (prop !== 'length' && (prop === undefined || !/^\d+$/u.test(prop))) return true
        } else if (callRet === 'number') {
          return true
        } else if (callRet === 'regexp') {
          if (prop === undefined || !REGEXP_NON_CALLABLE_PROPS.has(prop)) return true
        }
      }
      if (ts.isIdentifier(targetContainer) && BUILTIN_CALLABLE_IDENTIFIERS.has(targetContainer.text)) {
        return true
      }
    } finally {
      for (const id of pushedInnerIdents) {
        visitedIdents.delete(id)
      }
    }
    if (isCallableOrPrototypeExpression(ts, inner, visitedIdents) && (prop === 'bind' || prop === 'call' || prop === 'apply')) {
      return true
    }
    return false
  }
  if (ts.isIdentifier(unwrapped)) {
    return isCallableIdentifier(ts, unwrapped, visitedIdents)
  }
  return false
}

function staticPropertyNameText(ts: typeof TsNamespace, name: TsNamespace.PropertyName): string | undefined {
  if (ts.isIdentifier(name) || ts.isStringLiteral(name) || ts.isNoSubstitutionTemplateLiteral(name)) {
    return name.text
  }
  if (ts.isComputedPropertyName(name)) {
    return staticStringLiteral(ts, name.expression, 0, true)
  }
  return undefined
}

function bindingPatternDeclaresName(ts: typeof TsNamespace, pattern: TsNamespace.BindingName, targetName: string): boolean {
  if (ts.isIdentifier(pattern)) return pattern.text === targetName
  if (ts.isObjectBindingPattern(pattern)) {
    return pattern.elements.some(el => bindingPatternDeclaresName(ts, el.name, targetName))
  }
  if (ts.isArrayBindingPattern(pattern)) {
    return pattern.elements.some(el => ts.isBindingElement(el) && bindingPatternDeclaresName(ts, el.name, targetName))
  }
  return false
}

const WELL_KNOWN_SYMBOL_PROPS = new Set([
  'asyncIterator',
  'dispose',
  'asyncDispose',
  'hasInstance',
  'isConcatSpreadable',
  'iterator',
  'match',
  'matchAll',
  'replace',
  'search',
  'species',
  'split',
  'toPrimitive',
  'toStringTag',
  'unscopables',
])

function isFunctionLikeNode(ts: typeof TsNamespace, node: TsNamespace.Node): node is TsNamespace.FunctionLikeDeclaration {
  return ts.isFunctionDeclaration(node)
    || ts.isFunctionExpression(node)
    || ts.isArrowFunction(node)
    || ts.isMethodDeclaration(node)
    || ts.isConstructorDeclaration(node)
    || ts.isGetAccessorDeclaration(node)
    || ts.isSetAccessorDeclaration(node)
}

function statementListDeclaresBinding(
  ts: typeof TsNamespace,
  statements: readonly TsNamespace.Statement[],
  targetName: string,
  options?: { ignoreImports?: boolean },
): boolean {
  for (const stmt of statements) {
    if (ts.isFunctionDeclaration(stmt) && stmt.name?.text === targetName) return true
    if (ts.isClassDeclaration(stmt) && stmt.name?.text === targetName) return true
    if (ts.isEnumDeclaration(stmt) && stmt.name.text === targetName) return true
    if (ts.isModuleDeclaration(stmt) && ts.isIdentifier(stmt.name) && stmt.name.text === targetName) return true
    if (ts.isImportEqualsDeclaration(stmt) && stmt.name.text === targetName) return true
    if (options?.ignoreImports !== true && ts.isImportDeclaration(stmt) && stmt.importClause) {
      if (stmt.importClause.name?.text === targetName) return true
      const nb = stmt.importClause.namedBindings
      if (nb && ts.isNamespaceImport(nb) && nb.name.text === targetName) return true
      if (nb && ts.isNamedImports(nb) && nb.elements.some(e => e.name.text === targetName)) return true
    }
    if (ts.isVariableStatement(stmt)) {
      for (const decl of stmt.declarationList.declarations) {
        if (bindingPatternDeclaresName(ts, decl.name, targetName)) return true
      }
    }
  }
  return false
}

function scopeHasHoistedBinding(
  ts: typeof TsNamespace,
  scopeNode: TsNamespace.Node,
  targetName: string,
): boolean {
  let found = false
  const visitChild = (node: TsNamespace.Node): void => {
    if (found) return
    if (ts.isFunctionDeclaration(node)) {
      if (node.name?.text === targetName) {
        found = true
      }
      return
    }
    if (
      isFunctionLikeNode(ts, node)
      || ts.isClassDeclaration(node)
      || ts.isClassExpression(node)
      || ts.isClassStaticBlockDeclaration(node)
      || ts.isModuleDeclaration(node)
    ) {
      return
    }
    if (ts.isVariableStatement(node)) {
      if ((node.declarationList.flags & ts.NodeFlags.BlockScoped) === 0) {
        for (const decl of node.declarationList.declarations) {
          if (bindingPatternDeclaresName(ts, decl.name, targetName)) {
            found = true
            return
          }
        }
      }
    } else if (ts.isForStatement(node) || ts.isForInStatement(node) || ts.isForOfStatement(node)) {
      if (
        node.initializer
        && ts.isVariableDeclarationList(node.initializer)
        && (node.initializer.flags & ts.NodeFlags.BlockScoped) === 0
      ) {
        for (const decl of node.initializer.declarations) {
          if (bindingPatternDeclaresName(ts, decl.name, targetName)) {
            found = true
            return
          }
        }
      }
    }
    ts.forEachChild(node, visitChild)
  }
  ts.forEachChild(scopeNode, visitChild)
  return found
}

function hasLocalBinding(
  ts: typeof TsNamespace,
  ident: TsNamespace.Identifier,
  targetName: string,
  options?: { ignoreImports?: boolean },
): boolean {
  let prev: TsNamespace.Node = ident
  let cur: TsNamespace.Node | undefined = ident.parent
  while (cur) {
    if (ts.isParameter(cur) && bindingPatternDeclaresName(ts, cur.name, targetName)) {
      return true
    }
    if (ts.isCatchClause(cur) && cur.variableDeclaration && bindingPatternDeclaresName(ts, cur.variableDeclaration.name, targetName)) {
      return true
    }
    if (isFunctionLikeNode(ts, cur)) {
      const inParamsOrBody = prev === cur.body || cur.parameters.some(p => p === prev)
      if (inParamsOrBody) {
        for (const param of cur.parameters) {
          if (bindingPatternDeclaresName(ts, param.name, targetName)) return true
        }
        if ((ts.isFunctionDeclaration(cur) || ts.isFunctionExpression(cur)) && cur.name?.text === targetName) {
          return true
        }
      }
    }
    if ((ts.isClassExpression(cur) || ts.isClassDeclaration(cur)) && !cur.heritageClauses?.includes(prev as TsNamespace.HeritageClause)) {
      if (cur.name?.text === targetName) {
        return true
      }
    }
    if (
      ts.isBlock(cur)
      || ts.isSourceFile(cur)
      || ts.isModuleBlock(cur)
      || ts.isCaseClause(cur)
      || ts.isDefaultClause(cur)
    ) {
      if (statementListDeclaresBinding(ts, cur.statements, targetName, options)) {
        return true
      }
      const isHoistingBlock = ts.isBlock(cur)
        && cur.parent !== undefined
        && (isFunctionLikeNode(ts, cur.parent) || ts.isClassStaticBlockDeclaration(cur.parent))
        && cur.parent.body === cur
      if (ts.isSourceFile(cur) || ts.isModuleBlock(cur) || isHoistingBlock) {
        if (scopeHasHoistedBinding(ts, cur, targetName)) {
          return true
        }
      }
    } else if (ts.isCaseBlock(cur)) {
      for (const clause of cur.clauses) {
        if (statementListDeclaresBinding(ts, clause.statements, targetName, options)) {
          return true
        }
      }
    }
    if ((ts.isForStatement(cur) || ts.isForInStatement(cur) || ts.isForOfStatement(cur)) && cur.initializer && ts.isVariableDeclarationList(cur.initializer)) {
      for (const decl of cur.initializer.declarations) {
        if (bindingPatternDeclaresName(ts, decl.name, targetName)) {
          return true
        }
      }
    }
    prev = cur
    cur = cur.parent
  }
  return false
}

function hasLocalSelfBinding(ts: typeof TsNamespace, ident: TsNamespace.Identifier): boolean {
  return hasLocalBinding(ts, ident, 'self')
}

function isStaticSymbolAccessKey(
  ts: typeof TsNamespace,
  expr: TsNamespace.Expression,
  cordisSymbolsAliases: ReadonlySet<string>,
  cordisNamespaceAliases: ReadonlySet<string>,
): boolean {
  const unwrapped = unwrapParensAndCasts(ts, expr)
  if (ts.isCallExpression(unwrapped) && unwrapped.arguments.length === 1) {
    const callee = unwrapParensAndCasts(ts, unwrapped.expression)
    const prop = ts.isPropertyAccessExpression(callee)
      ? callee.name.text
      : ts.isElementAccessExpression(callee)
        ? staticStringLiteral(ts, callee.argumentExpression, 0, true)
        : undefined
    if (prop === 'for' && (ts.isPropertyAccessExpression(callee) || ts.isElementAccessExpression(callee))) {
      const calleeBase = unwrapParensAndCasts(ts, callee.expression)
      if (ts.isIdentifier(calleeBase) && calleeBase.text === 'Symbol' && !hasLocalBinding(ts, calleeBase, 'Symbol')) {
        return staticStringLiteral(ts, unwrapped.arguments[0]!, 0, true) !== undefined
      }
    }
    return false
  }
  if (ts.isPropertyAccessExpression(unwrapped)) {
    const base = unwrapParensAndCasts(ts, unwrapped.expression)
    if (ts.isIdentifier(base)) {
      if (base.text === 'Symbol' && WELL_KNOWN_SYMBOL_PROPS.has(unwrapped.name.text) && !hasLocalBinding(ts, base, 'Symbol')) {
        return true
      }
      if (cordisSymbolsAliases.has(base.text) && !hasLocalBinding(ts, base, base.text, { ignoreImports: true })) {
        return true
      }
    }
    if (ts.isPropertyAccessExpression(base) && base.name.text === 'symbols') {
      const root = unwrapParensAndCasts(ts, base.expression)
      if (ts.isIdentifier(root) && cordisNamespaceAliases.has(root.text) && !hasLocalBinding(ts, root, root.text, { ignoreImports: true })) {
        return true
      }
    }
  }
  return false
}

function hasExportModifier(ts: typeof TsNamespace, node: TsNamespace.Node): boolean {
  if (!ts.canHaveModifiers(node)) return false
  const mods = ts.getModifiers(node)
  return mods?.some(m => m.kind === ts.SyntaxKind.ExportKeyword) ?? false
}

function isPropertyNameOrMemberKey(ts: typeof TsNamespace, node: TsNamespace.Identifier): boolean {
  const parent = node.parent
  if (!parent) return false
  if (ts.isPropertyAccessExpression(parent) && parent.name === node) return true
  if (ts.isPropertyAssignment(parent) && parent.name === node) return true
  if (ts.isPropertyDeclaration(parent) && parent.name === node) return true
  if (ts.isPropertySignature(parent) && parent.name === node) return true
  if (ts.isMethodDeclaration(parent) && parent.name === node) return true
  if (ts.isMethodSignature(parent) && parent.name === node) return true
  if (ts.isGetAccessorDeclaration(parent) && parent.name === node) return true
  if (ts.isSetAccessorDeclaration(parent) && parent.name === node) return true
  if (ts.isImportSpecifier(parent) || ts.isExportSpecifier(parent)) return true
  if (ts.isBindingElement(parent) && parent.propertyName === node) return true
  if (ts.isEnumMember(parent) && parent.name === node) return true
  if (ts.isLabeledStatement(parent) && parent.label === node) return true
  if (ts.isBreakOrContinueStatement(parent) && parent.label === node) return true
  return false
}

function isInsideTypePosition(ts: typeof TsNamespace, node: TsNamespace.Node): boolean {
  let cur: TsNamespace.Node | undefined = node.parent
  while (cur) {
    if (
      ts.isTypeNode(cur)
      || ts.isTypeAliasDeclaration(cur)
      || ts.isInterfaceDeclaration(cur)
      || ts.isTypeParameterDeclaration(cur)
    ) {
      return true
    }
    if (ts.isImportClause(cur) && cur.isTypeOnly) return true
    if (ts.isImportSpecifier(cur) && cur.isTypeOnly) return true
    if (ts.isExportDeclaration(cur) && cur.isTypeOnly) return true
    if (ts.isExportSpecifier(cur) && cur.isTypeOnly) return true
    cur = cur.parent
  }
  return false
}

function isCtxExpression(ts: typeof TsNamespace, expr: TsNamespace.Expression): boolean {
  const unwrapped = unwrapParensAndCasts(ts, expr)
  if (ts.isIdentifier(unwrapped) && unwrapped.text === 'ctx') return true
  if (ts.isPropertyAccessExpression(unwrapped)) {
    return unwrapParensAndCasts(ts, unwrapped.expression).kind === ts.SyntaxKind.ThisKeyword
      && unwrapped.name.text === 'ctx'
  }
  if (ts.isElementAccessExpression(unwrapped)) {
    return unwrapParensAndCasts(ts, unwrapped.expression).kind === ts.SyntaxKind.ThisKeyword
      && staticStringLiteral(ts, unwrapped.argumentExpression, 0, true) === 'ctx'
  }
  return false
}

function isDeclarationName(ts: typeof TsNamespace, node: TsNamespace.Identifier): boolean {
  const p = node.parent
  if (!p) return false
  if (ts.isVariableDeclaration(p) && p.name === node) return true
  if (ts.isParameter(p) && p.name === node) return true
  if (ts.isFunctionDeclaration(p) && p.name === node) return true
  if (ts.isFunctionExpression(p) && p.name === node) return true
  if (ts.isClassDeclaration(p) && p.name === node) return true
  if (ts.isClassExpression(p) && p.name === node) return true
  if (ts.isEnumDeclaration(p) && p.name === node) return true
  if (ts.isBindingElement(p) && p.name === node) return true
  if (ts.isImportClause(p) && p.name === node) return true
  if (ts.isNamespaceImport(p) && p.name === node) return true
  return false
}

export function inspectHotplugAstSafetyWithTs(
  ts: typeof TsNamespace,
  files: readonly RayHotplugAstSourceFile[],
  options: Readonly<{
    declaredPermissions?: RayHotplugDeclaredPermissions
  }> = {},
): RayHotplugAstInspectionResult {
  const violations: RayHotplugAstViolation[] = []
  const observedHostApis = new Set<RayHotplugHostApi>()
  const fileDigests: Array<{ path: string; sha256: string }> = []

  const sortedFiles = [...files]
    .filter(f => RUNTIME_SOURCE_EXT_RE.test(f.path))
    .sort((a, b) => a.path.localeCompare(b.path))

  for (const file of sortedFiles) {
    fileDigests.push({
      path: file.path,
      sha256: createHash('sha256').update(file.content, 'utf8').digest('hex'),
    })

    const sf = ts.createSourceFile(
      file.path,
      file.content,
      ts.ScriptTarget.ES2024,
      true,
      scriptKindForPath(ts, file.path),
    )

    const seenViolations = new Set<string>()
    const addViolation = (code: RayHotplugAstViolationCode, node: TsNamespace.Node, message: string): void => {
      const pos = node.getStart(sf)
      const lc = sf.getLineAndCharacterOfPosition(pos)
      const line = lc.line + 1
      const key = `${code}:${file.path}:${line}:${message}`
      if (seenViolations.has(key)) return
      seenViolations.add(key)
      violations.push({
        code,
        file: file.path,
        line,
        message,
      })
    }

    const parseDiagnostics = (sf as unknown as { parseDiagnostics?: readonly TsNamespace.DiagnosticWithLocation[] }).parseDiagnostics
    if (Array.isArray(parseDiagnostics) && parseDiagnostics.length > 0) {
      const first = parseDiagnostics[0]!
      const msg = ts.flattenDiagnosticMessageText(first.messageText, ' ')
      const line = first.start !== undefined ? sf.getLineAndCharacterOfPosition(first.start).line + 1 : 1
      violations.push({
        code: 'RAY_AST_SYNTAX_ERROR',
        file: file.path,
        line,
        message: `Syntax error in ${file.path}:${line}: ${msg}`,
      })
      continue
    }

    if (sf.referencedFiles.length > 0 || sf.typeReferenceDirectives.length > 0) {
      addViolation('RAY_AST_BANNED_MODULE', sf, 'Triple-slash reference directives are forbidden in Ray hotplug plugins')
    }

    const ctxAliases = new Set<string>()
    const ctxGetAliases = new Set<string>()
    const ctxInjectAliases = new Set<string>()
    const ctxReflectAliases = new Set<string>()
    const objectAliases = new Set<string>()
    const cordisSymbolsAliases = new Set<string>()
    const cordisNamespaceAliases = new Set<string>()
    for (const stmt of sf.statements) {
      if (
        ts.isImportDeclaration(stmt)
        && ts.isStringLiteral(stmt.moduleSpecifier)
        && stmt.moduleSpecifier.text === '@deepseek-ai/cordis'
        && stmt.importClause
        && !stmt.importClause.isTypeOnly
      ) {
        const nb = stmt.importClause.namedBindings
        if (nb && ts.isNamespaceImport(nb)) {
          cordisNamespaceAliases.add(nb.name.text)
        } else if (nb && ts.isNamedImports(nb)) {
          for (const el of nb.elements) {
            if (!el.isTypeOnly && (el.propertyName ?? el.name).text === 'symbols') {
              cordisSymbolsAliases.add(el.name.text)
            }
          }
        }
      }
    }

    const isObjectGlobalLike = (expr: TsNamespace.Expression): boolean => {
      const unwrapped = unwrapParensAndCasts(ts, expr)
      return ts.isIdentifier(unwrapped) && (unwrapped.text === 'Object' || objectAliases.has(unwrapped.text))
    }

    const isCtxLike = (expr: TsNamespace.Expression): boolean => {
      const unwrapped = unwrapParensAndCasts(ts, expr)
      if (isCtxExpression(ts, unwrapped)) return true
      return ts.isIdentifier(unwrapped) && ctxAliases.has(unwrapped.text)
    }

    const isCtxReflectLike = (expr: TsNamespace.Expression): boolean => {
      const unwrapped = unwrapParensAndCasts(ts, expr)
      if (ts.isIdentifier(unwrapped) && ctxReflectAliases.has(unwrapped.text)) return true
      if (ts.isPropertyAccessExpression(unwrapped) && unwrapped.name.text === 'reflect' && isCtxLike(unwrapped.expression)) {
        return true
      }
      if (ts.isElementAccessExpression(unwrapped) && staticStringLiteral(ts, unwrapped.argumentExpression, 0, true) === 'reflect' && isCtxLike(unwrapped.expression)) {
        return true
      }
      return false
    }

    const inspectModuleSpecifier = (
      specifier: string,
      node: TsNamespace.ImportDeclaration | TsNamespace.ExportDeclaration | TsNamespace.ImportEqualsDeclaration | TsNamespace.ModuleDeclaration,
    ): void => {
      const validation = validateHotplugModuleSpecifier(specifier, file.path)
      if (!validation.ok) {
        addViolation(validation.code, node, validation.reason)
        return
      }
      if (ts.isModuleDeclaration(node)) {
        if (validation.kind === 'tier-a' || validation.kind === 'tier-b-fs' || validation.kind === 'tier-b-fs-promises') {
          addViolation('RAY_AST_BANNED_MODULE', node, `Ambient module declaration "${specifier}" for built-in module is forbidden`)
        }
        return
      }
      if (validation.kind === 'tier-b-fs' || validation.kind === 'tier-b-fs-promises') {
        const allowedSet = validation.kind === 'tier-b-fs' ? FS_READ_ONLY_EXPORTS : FS_PROMISES_READ_ONLY_EXPORTS
        if (ts.isImportEqualsDeclaration(node)) {
          addViolation('RAY_AST_BANNED_FS_WRITE', node, `Opaque import-equals of "${specifier}" is forbidden; use named read-only imports only`)
          return
        }
        if (ts.isImportDeclaration(node)) {
          const clause = node.importClause
          if (!clause) return
          if (clause.isTypeOnly) return
          if (clause.name !== undefined) {
            addViolation('RAY_AST_BANNED_FS_WRITE', clause, `Default import from "${specifier}" is forbidden; use named read-only imports only`)
          }
          const nb = clause.namedBindings
          if (nb !== undefined) {
            if (ts.isNamespaceImport(nb)) {
              addViolation('RAY_AST_BANNED_FS_WRITE', nb, `Namespace import from "${specifier}" is forbidden; use named read-only imports only`)
            } else if (ts.isNamedImports(nb)) {
              for (const el of nb.elements) {
                if (el.isTypeOnly) continue
                const imported = (el.propertyName ?? el.name).text
                if (!allowedSet.has(imported)) {
                  addViolation('RAY_AST_BANNED_FS_WRITE', el, `Banned fs write/opaque API "${imported}" from "${specifier}"`)
                }
              }
            }
          }
          return
        }
        if (ts.isExportDeclaration(node)) {
          if (node.isTypeOnly) return
          if (!node.exportClause || ts.isNamespaceExport(node.exportClause)) {
            addViolation('RAY_AST_BANNED_FS_WRITE', node, `Wildcard/namespace re-export from "${specifier}" is forbidden`)
            return
          }
          for (const el of node.exportClause.elements) {
            if (el.isTypeOnly) continue
            const exported = (el.propertyName ?? el.name).text
            if (!allowedSet.has(exported)) {
              addViolation('RAY_AST_BANNED_FS_WRITE', el, `Banned fs write/opaque export "${exported}" from "${specifier}"`)
            }
          }
        }
      }
    }

    const recordInjectStringsFromInitializer = (init: TsNamespace.Expression | undefined, ownerNode: TsNamespace.Node): void => {
      if (!init) return
      const expr = unwrapParensAndCasts(ts, init)
      if (ts.isArrayLiteralExpression(expr)) {
        for (const el of expr.elements) {
          if (ts.isExpression(el)) {
            const s = staticStringLiteral(ts, el)
            if (s !== undefined) {
              if (HOST_API_SET.has(s)) observedHostApis.add(s as RayHotplugHostApi)
              else if (isProtectedHotplugHostService(s)) {
                addViolation('RAY_AST_BANNED_MODULE', el, `Protected service "${s}" cannot be injected`)
              }
            }
          }
        }
      } else if (ts.isObjectLiteralExpression(expr)) {
        for (const prop of expr.properties) {
          if (ts.isPropertyAssignment(prop) || ts.isShorthandPropertyAssignment(prop)) {
            const nameText = prop.name ? staticPropertyNameText(ts, prop.name) : undefined
            if (nameText !== undefined) {
              if (HOST_API_SET.has(nameText)) observedHostApis.add(nameText as RayHotplugHostApi)
              else if (isProtectedHotplugHostService(nameText)) {
                addViolation('RAY_AST_BANNED_MODULE', prop, `Protected service "${nameText}" cannot be injected`)
              }
            }
          }
        }
      }
      void ownerNode
    }

    const inspectCtxServiceAccess = (serviceKey: string, node: TsNamespace.Node, label: string): void => {
      if (HOST_API_SET.has(serviceKey)) {
        observedHostApis.add(serviceKey as RayHotplugHostApi)
      } else if (isProtectedHotplugHostService(serviceKey)) {
        addViolation('RAY_AST_BANNED_MODULE', node, `Protected Host service ${label} cannot be accessed`)
      }
    }

    const visit = (node: TsNamespace.Node): void => {
      // 0. WithStatement ban
      if (ts.isWithStatement(node)) {
        addViolation('RAY_AST_GLOBAL_ESCAPE', node, 'with statement is forbidden in Ray hotplug plugins')
      }

      // 1. Imports / Exports / Self-attestation
      if (ts.isImportDeclaration(node)) {
        if (ts.isStringLiteral(node.moduleSpecifier)) {
          inspectModuleSpecifier(node.moduleSpecifier.text, node)
        }
      } else if (ts.isExportDeclaration(node)) {
        if (node.moduleSpecifier && ts.isStringLiteral(node.moduleSpecifier)) {
          inspectModuleSpecifier(node.moduleSpecifier.text, node)
        }
        if (node.exportClause && ts.isNamedExports(node.exportClause)) {
          for (const el of node.exportClause.elements) {
            if (SELF_ATTEST_EXPORTS.has(el.name.text)) {
              addViolation('RAY_SELF_ATTESTATION_REJECTED', el, `Exporting self-attestation function "${el.name.text}" is forbidden`)
            }
          }
        }
      } else if (ts.isImportEqualsDeclaration(node)) {
        if (ts.isExternalModuleReference(node.moduleReference) && ts.isStringLiteral(node.moduleReference.expression)) {
          inspectModuleSpecifier(node.moduleReference.expression.text, node)
        }
      } else if (ts.isModuleDeclaration(node) && ts.isStringLiteral(node.name)) {
        inspectModuleSpecifier(node.name.text, node)
      } else if (ts.isFunctionDeclaration(node) && hasExportModifier(ts, node) && node.name && SELF_ATTEST_EXPORTS.has(node.name.text)) {
        addViolation('RAY_SELF_ATTESTATION_REJECTED', node, `Exporting self-attestation function "${node.name.text}" is forbidden`)
      } else if (ts.isModuleDeclaration(node) && hasExportModifier(ts, node) && ts.isIdentifier(node.name) && SELF_ATTEST_EXPORTS.has(node.name.text)) {
        addViolation('RAY_SELF_ATTESTATION_REJECTED', node, `Exporting self-attestation namespace "${node.name.text}" is forbidden`)
      } else if (ts.isVariableStatement(node) && hasExportModifier(ts, node)) {
        for (const decl of node.declarationList.declarations) {
          if (ts.isIdentifier(decl.name)) {
            if (SELF_ATTEST_EXPORTS.has(decl.name.text)) {
              addViolation('RAY_SELF_ATTESTATION_REJECTED', decl, `Exporting self-attestation "${decl.name.text}" is forbidden`)
            }
            if (decl.name.text === 'inject') {
              recordInjectStringsFromInitializer(decl.initializer, decl)
            }
          }
        }
      } else if (ts.isPropertyDeclaration(node)) {
        const propName = staticPropertyNameText(ts, node.name)
        if (propName === 'inject') {
          recordInjectStringsFromInitializer(node.initializer, node)
        } else if (propName !== undefined && SELF_ATTEST_EXPORTS.has(propName)) {
          addViolation('RAY_SELF_ATTESTATION_REJECTED', node, `Self-attestation member "${propName}" is forbidden`)
        }
      } else if (ts.isMethodDeclaration(node) && !isInsideTypePosition(ts, node)) {
        const methName = staticPropertyNameText(ts, node.name)
        if (methName !== undefined && SELF_ATTEST_EXPORTS.has(methName)) {
          addViolation('RAY_SELF_ATTESTATION_REJECTED', node, `Self-attestation method "${methName}" is forbidden`)
        }
      } else if ((ts.isGetAccessorDeclaration(node) || ts.isSetAccessorDeclaration(node)) && !isInsideTypePosition(ts, node)) {
        const accName = staticPropertyNameText(ts, node.name)
        if (accName !== undefined && SELF_ATTEST_EXPORTS.has(accName)) {
          addViolation('RAY_SELF_ATTESTATION_REJECTED', node, `Self-attestation accessor "${accName}" is forbidden`)
        }
      } else if (ts.isObjectLiteralExpression(node) && !isInsideTypePosition(ts, node)) {
        for (const prop of node.properties) {
          if ((ts.isPropertyAssignment(prop) || ts.isMethodDeclaration(prop) || ts.isShorthandPropertyAssignment(prop) || ts.isGetAccessorDeclaration(prop) || ts.isSetAccessorDeclaration(prop)) && prop.name) {
            const pName = staticPropertyNameText(ts, prop.name)
            if (pName === 'inject' && ts.isPropertyAssignment(prop)) {
              recordInjectStringsFromInitializer(prop.initializer, prop)
            } else if (pName !== undefined && SELF_ATTEST_EXPORTS.has(pName)) {
              addViolation('RAY_SELF_ATTESTATION_REJECTED', prop, `Self-attestation property "${pName}" is forbidden`)
            }
          }
        }
      }

      // Self-attestation property assignments (x.verifyTrial = ..., x['verifyLive'] = ...)
      if (ts.isBinaryExpression(node) && node.operatorToken.kind === ts.SyntaxKind.EqualsToken && !isInsideTypePosition(ts, node)) {
        const lhs = unwrapParensAndCasts(ts, node.left)
        const targetProp = ts.isPropertyAccessExpression(lhs)
          ? lhs.name.text
          : ts.isElementAccessExpression(lhs)
            ? staticStringLiteral(ts, lhs.argumentExpression, 0, true)
            : undefined
        if (targetProp !== undefined && SELF_ATTEST_EXPORTS.has(targetProp)) {
          addViolation('RAY_SELF_ATTESTATION_REJECTED', node, `Assigning self-attestation property "${targetProp}" is forbidden`)
        }
      }

      // 2. Dynamic import()
      if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) {
        addViolation('RAY_AST_DYNAMIC_IMPORT', node, 'Dynamic import() is forbidden in Ray hotplug plugins')
      }

      // 3. NewExpression / CallExpression codegen, require, Reflect, Object.defineProperty, ctx.get/inject
      if (ts.isCallExpression(node) || ts.isNewExpression(node)) {
        const callee = unwrapParensAndCasts(ts, node.expression)
        if (ts.isIdentifier(callee)) {
          if (callee.text === 'require' || callee.text === 'createRequire') {
            addViolation('RAY_AST_DYNAMIC_REQUIRE', node, `Dynamic ${callee.text}() is forbidden in Ray hotplug plugins`)
          } else if (CODEGEN_GLOBAL_NAMES.has(callee.text)) {
            addViolation('RAY_AST_DYNAMIC_CODEGEN', node, `Dynamic codegen via ${callee.text}() is forbidden`)
          } else if (ctxGetAliases.has(callee.text) || ctxInjectAliases.has(callee.text)) {
            const firstArg = node.arguments?.[0] ? unwrapParensAndCasts(ts, node.arguments[0]) : undefined
            if (firstArg) {
              const str = staticStringLiteral(ts, firstArg)
              if (str !== undefined) {
                inspectCtxServiceAccess(str, node, `"${str}"`)
              } else if (ctxInjectAliases.has(callee.text)) {
                recordInjectStringsFromInitializer(firstArg, node)
              }
            }
          }
        } else if (ts.isPropertyAccessExpression(callee) || ts.isElementAccessExpression(callee)) {
          const propName = ts.isPropertyAccessExpression(callee)
            ? callee.name.text
            : staticStringLiteral(ts, callee.argumentExpression, 0, true)
          const base = unwrapParensAndCasts(ts, callee.expression)
          if (ts.isIdentifier(base) && propName !== undefined) {
            if (base.text === 'require' && (propName === 'resolve' || propName === 'cache')) {
              addViolation('RAY_AST_DYNAMIC_REQUIRE', node, `require.${propName} is forbidden`)
            } else if (GLOBAL_OBJECT_NAMES.has(base.text) && (base.text !== 'self' || !hasLocalSelfBinding(ts, base))) {
              if (CODEGEN_GLOBAL_NAMES.has(propName)) {
                addViolation('RAY_AST_DYNAMIC_CODEGEN', node, `${base.text}.${propName} is forbidden`)
              } else if (propName === 'require') {
                addViolation('RAY_AST_DYNAMIC_REQUIRE', node, `${base.text}.require is forbidden`)
              }
            } else if (base.text === 'Reflect') {
              addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Reflect.${propName} is forbidden`)
            } else if (isObjectGlobalLike(base) && propName === 'defineProperty') {
              const propArg = node.arguments?.[1] ? staticStringLiteral(ts, node.arguments[1], 0, true) : undefined
              if (propArg !== undefined && SELF_ATTEST_EXPORTS.has(propArg)) {
                addViolation('RAY_SELF_ATTESTATION_REJECTED', node, `Defining self-attestation property "${propArg}" is forbidden`)
              }
            }
          }
          // ctx.get('...') / ctx['get']('...') / ctx.reflect.get('...') / ctx.inject(['...'])
          if ((propName === 'get' || propName === 'inject') && (isCtxLike(base) || (propName === 'get' && isCtxReflectLike(base)))) {
            const firstArg = node.arguments?.[0] ? unwrapParensAndCasts(ts, node.arguments[0]) : undefined
            if (firstArg) {
              const str = staticStringLiteral(ts, firstArg)
              if (str !== undefined) {
                inspectCtxServiceAccess(str, node, `"${str}"`)
              } else if (propName === 'inject') {
                recordInjectStringsFromInitializer(firstArg, node)
              }
            }
          }
        }
      }

      // 4. PropertyAccessExpression & ElementAccessExpression checks
      if (ts.isPropertyAccessExpression(node) && !isInsideTypePosition(ts, node)) {
        const propName = node.name.text
        const base = unwrapParensAndCasts(ts, node.expression)

        if (propName === 'createRequire' || propName === 'mainModule') {
          addViolation('RAY_AST_DYNAMIC_REQUIRE', node, `Access to ".${propName}" is forbidden`)
        }
        if (propName === 'constructor') {
          addViolation('RAY_AST_DYNAMIC_CODEGEN', node, 'Access to ".constructor" is forbidden')
        }
        if (propName === '__proto__' || propName === 'prepareStackTrace') {
          addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Access to ".${propName}" is forbidden`)
        }
        if (ts.isMetaProperty(base) && base.keywordToken === ts.SyntaxKind.ImportKeyword && propName === 'resolve') {
          addViolation('RAY_AST_DYNAMIC_IMPORT', node, 'import.meta.resolve is forbidden in Ray hotplug plugins')
        }
        if (ts.isIdentifier(base)) {
          if (base.text === 'process') {
            if (!SAFE_PROCESS_PROPS.has(propName)) {
              addViolation('RAY_AST_BANNED_PROCESS_API', node, `Banned process.${propName} access`)
            }
          } else if (GLOBAL_OBJECT_NAMES.has(base.text) && (base.text !== 'self' || !hasLocalSelfBinding(ts, base))) {
            if (propName === 'process') {
              addViolation('RAY_AST_BANNED_PROCESS_API', node, `${base.text}.process access is forbidden`)
            } else if (CODEGEN_GLOBAL_NAMES.has(propName)) {
              addViolation('RAY_AST_DYNAMIC_CODEGEN', node, `${base.text}.${propName} access is forbidden`)
            } else if (propName === 'require') {
              addViolation('RAY_AST_DYNAMIC_REQUIRE', node, `${base.text}.require access is forbidden`)
            } else {
              addViolation('RAY_AST_GLOBAL_ESCAPE', node, `${base.text}.${propName} access is forbidden`)
            }
          } else if (base.text === 'Reflect') {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Reflect.${propName} access is forbidden`)
          } else if (isObjectGlobalLike(base)) {
            if (BANNED_OBJECT_REFLECT_METHODS.has(propName)) {
              addViolation('RAY_AST_GLOBAL_ESCAPE', node, `${base.text}.${propName} is forbidden`)
            } else if (propName === 'getPrototypeOf') {
              const parent = node.parent
              const isDirectObjectCall = base.text === 'Object'
                && parent !== undefined
                && ts.isCallExpression(parent)
                && parent.expression === node
              if (!isDirectObjectCall) {
                addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Aliasing or indirect access to ${base.text}.getPrototypeOf is forbidden`)
              }
            }
          } else if (isCtxLike(base)) {
            inspectCtxServiceAccess(propName, node, `"ctx.${propName}"`)
          }
        } else if (isCtxLike(base)) {
          inspectCtxServiceAccess(propName, node, `"this.ctx.${propName}"`)
        }
      }

      if (ts.isElementAccessExpression(node) && !isInsideTypePosition(ts, node)) {
        const base = unwrapParensAndCasts(ts, node.expression)
        const literalKey = staticStringLiteral(ts, node.argumentExpression, 0, true)
        if (literalKey === 'constructor') {
          addViolation('RAY_AST_DYNAMIC_CODEGEN', node, 'Access to ["constructor"] is forbidden')
        } else if (literalKey === 'createRequire' || literalKey === 'mainModule') {
          addViolation('RAY_AST_DYNAMIC_REQUIRE', node, `Access to [${JSON.stringify(literalKey)}] is forbidden`)
        } else if (literalKey === '__proto__' || literalKey === 'prepareStackTrace') {
          addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Access to [${JSON.stringify(literalKey)}] is forbidden`)
        } else if (ts.isMetaProperty(base) && base.keywordToken === ts.SyntaxKind.ImportKeyword && literalKey === 'resolve') {
          addViolation('RAY_AST_DYNAMIC_IMPORT', node, 'import.meta["resolve"] is forbidden in Ray hotplug plugins')
        } else if (literalKey === undefined && isCallableOrPrototypeExpression(ts, base)) {
          addViolation('RAY_AST_DYNAMIC_CODEGEN', node, 'Non-static computed property access on function/callable/prototype expression is forbidden')
        }
        if (ts.isIdentifier(base) && (base.text === 'process' || base.text === 'Reflect' || (GLOBAL_OBJECT_NAMES.has(base.text) && (base.text !== 'self' || !hasLocalSelfBinding(ts, base))))) {
          if (literalKey === undefined) {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Computed property access on "${base.text}" is forbidden`)
          } else if (base.text === 'process' && !SAFE_PROCESS_PROPS.has(literalKey)) {
            addViolation('RAY_AST_BANNED_PROCESS_API', node, `Banned process[${JSON.stringify(literalKey)}] access`)
          } else if (base.text === 'Reflect' || (GLOBAL_OBJECT_NAMES.has(base.text) && BANNED_GLOBAL_COMPUTED_KEYS.has(literalKey))) {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Banned ${base.text}[${JSON.stringify(literalKey)}] access`)
          } else if (GLOBAL_OBJECT_NAMES.has(base.text)) {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Banned ${base.text}[${JSON.stringify(literalKey)}] access`)
          }
        } else if (isObjectGlobalLike(base)) {
          const baseName = ts.isIdentifier(base) ? base.text : 'Object'
          if (literalKey === undefined) {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Computed property access on "${baseName}" is forbidden`)
          } else if (BANNED_OBJECT_REFLECT_METHODS.has(literalKey) || literalKey === 'getPrototypeOf') {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Banned ${baseName}[${JSON.stringify(literalKey)}] access`)
          }
        } else if (isCtxLike(base)) {
          if (literalKey !== undefined) {
            inspectCtxServiceAccess(literalKey, node, `"ctx[${JSON.stringify(literalKey)}]"`)
          } else if (!isStaticSymbolAccessKey(ts, node.argumentExpression, cordisSymbolsAliases, cordisNamespaceAliases)) {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, 'Non-static computed property access on ctx is forbidden')
          }
        } else if (isCtxReflectLike(base)) {
          if (literalKey !== undefined) {
            inspectCtxServiceAccess(literalKey, node, `"ctx.reflect[${JSON.stringify(literalKey)}]"`)
          } else {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, 'Non-static computed property access on ctx.reflect is forbidden')
          }
        }
      }

      // 5. Destructuring (`ObjectBindingPattern` for constructor/__proto__, plus `ctx`/`process`/`globalThis` aliasing & destructuring)
      if (ts.isObjectBindingPattern(node) && !isInsideTypePosition(ts, node)) {
        for (const el of node.elements) {
          const propKey = el.propertyName
            ? staticPropertyNameText(ts, el.propertyName)
            : (ts.isIdentifier(el.name) ? el.name.text : undefined)
          if (propKey === 'constructor') {
            addViolation('RAY_AST_DYNAMIC_CODEGEN', el, 'Destructuring "constructor" is forbidden')
          } else if (propKey === '__proto__') {
            addViolation('RAY_AST_GLOBAL_ESCAPE', el, 'Destructuring "__proto__" is forbidden')
          }
        }
      }

      if (ts.isVariableDeclaration(node) && node.initializer) {
        const init = unwrapParensAndCasts(ts, node.initializer)
        if (ts.isIdentifier(node.name)) {
          if (isCtxLike(init)) {
            ctxAliases.add(node.name.text)
          } else if (isCtxReflectLike(init)) {
            ctxReflectAliases.add(node.name.text)
          } else if (isObjectGlobalLike(init)) {
            objectAliases.add(node.name.text)
          } else if (ts.isPropertyAccessExpression(init) && isCtxLike(init.expression)) {
            if (init.name.text === 'get') ctxGetAliases.add(node.name.text)
            else if (init.name.text === 'inject') ctxInjectAliases.add(node.name.text)
          } else if (ts.isElementAccessExpression(init) && isCtxLike(init.expression)) {
            const k = staticStringLiteral(ts, init.argumentExpression, 0, true)
            if (k === 'get') ctxGetAliases.add(node.name.text)
            else if (k === 'inject') ctxInjectAliases.add(node.name.text)
          }
        } else if (ts.isObjectBindingPattern(node.name)) {
          if (ts.isIdentifier(init) && init.text === 'process') {
            for (const el of node.name.elements) {
              const propKey = el.propertyName
                ? staticPropertyNameText(ts, el.propertyName)
                : (ts.isIdentifier(el.name) ? el.name.text : undefined)
              if (propKey === undefined || !SAFE_PROCESS_PROPS.has(propKey)) {
                addViolation('RAY_AST_BANNED_PROCESS_API', el, `Destructuring process (${propKey ?? 'rest'}) is forbidden`)
              }
            }
          } else if (isCtxLike(init)) {
            for (const el of node.name.elements) {
              const propKey = el.propertyName
                ? staticPropertyNameText(ts, el.propertyName)
                : (ts.isIdentifier(el.name) ? el.name.text : undefined)
              if (propKey === 'get' && ts.isIdentifier(el.name)) {
                ctxGetAliases.add(el.name.text)
              } else if (propKey === 'inject' && ts.isIdentifier(el.name)) {
                ctxInjectAliases.add(el.name.text)
              } else if (propKey === 'reflect' && ts.isIdentifier(el.name)) {
                ctxReflectAliases.add(el.name.text)
              } else if (propKey !== undefined) {
                inspectCtxServiceAccess(propKey, el, `"${propKey}"`)
              }
            }
          } else if (ts.isIdentifier(init) && (init.text === 'Reflect' || (GLOBAL_OBJECT_NAMES.has(init.text) && (init.text !== 'self' || !hasLocalSelfBinding(ts, init))))) {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Destructuring ${init.text} is forbidden`)
          } else if (isObjectGlobalLike(init)) {
            for (const el of node.name.elements) {
              if (el.dotDotDotToken) {
                addViolation('RAY_AST_GLOBAL_ESCAPE', el, 'Rest destructuring Object is forbidden')
                continue
              }
              const propKey = el.propertyName
                ? staticPropertyNameText(ts, el.propertyName)
                : (ts.isIdentifier(el.name) ? el.name.text : undefined)
              if (propKey === undefined || BANNED_OBJECT_REFLECT_METHODS.has(propKey) || propKey === 'getPrototypeOf') {
                addViolation('RAY_AST_GLOBAL_ESCAPE', el, `Destructuring Object.${propKey ?? '<computed>'} is forbidden`)
              }
            }
          }
        }
      }

      if (ts.isBinaryExpression(node) && node.operatorToken.kind === ts.SyntaxKind.EqualsToken && !isInsideTypePosition(ts, node)) {
        const lhs = unwrapParensAndCasts(ts, node.left)
        const rhs = unwrapParensAndCasts(ts, node.right)
        if (ts.isObjectLiteralExpression(lhs)) {
          if (ts.isIdentifier(rhs) && rhs.text === 'process') {
            for (const prop of lhs.properties) {
              const propKey = ts.isPropertyAssignment(prop) || ts.isShorthandPropertyAssignment(prop)
                ? (prop.name ? staticPropertyNameText(ts, prop.name) : undefined)
                : undefined
              if (propKey === undefined || !SAFE_PROCESS_PROPS.has(propKey)) {
                addViolation('RAY_AST_BANNED_PROCESS_API', prop, `Destructuring process (${propKey ?? 'rest'}) is forbidden`)
              }
            }
          } else if (isCtxLike(rhs)) {
            for (const prop of lhs.properties) {
              const propKey = ts.isPropertyAssignment(prop) || ts.isShorthandPropertyAssignment(prop)
                ? (prop.name ? staticPropertyNameText(ts, prop.name) : undefined)
                : undefined
              if (propKey !== undefined) {
                inspectCtxServiceAccess(propKey, prop, `"${propKey}"`)
              }
            }
          } else if (ts.isIdentifier(rhs) && (rhs.text === 'Reflect' || (GLOBAL_OBJECT_NAMES.has(rhs.text) && (rhs.text !== 'self' || !hasLocalSelfBinding(ts, rhs))))) {
            addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Destructuring ${rhs.text} is forbidden`)
          } else if (isObjectGlobalLike(rhs)) {
            for (const prop of lhs.properties) {
              const propKey = ts.isPropertyAssignment(prop) || ts.isShorthandPropertyAssignment(prop)
                ? (prop.name ? staticPropertyNameText(ts, prop.name) : undefined)
                : undefined
              if (propKey === undefined || BANNED_OBJECT_REFLECT_METHODS.has(propKey) || propKey === 'getPrototypeOf') {
                addViolation('RAY_AST_GLOBAL_ESCAPE', prop, `Destructuring Object.${propKey ?? '<computed>'} is forbidden`)
              }
            }
          }
        }
      }

      // 6. Bare identifier aliasing/references to `eval`, `Function`, `require`, `createRequire`, `process`, global objects, `Reflect`
      if (ts.isIdentifier(node) && !isInsideTypePosition(ts, node) && !isPropertyNameOrMemberKey(ts, node) && !isDeclarationName(ts, node)) {
        const parent = node.parent
        const isSafeProcessMemberBase = node.text === 'process'
          && parent
          && (
            (ts.isPropertyAccessExpression(parent) && parent.expression === node && SAFE_PROCESS_PROPS.has(parent.name.text))
            || (ts.isElementAccessExpression(parent) && parent.expression === node && (() => {
              const lit = staticStringLiteral(ts, parent.argumentExpression, 0, true)
              return lit !== undefined && SAFE_PROCESS_PROPS.has(lit)
            })())
          )
        const isHandledMemberAccess = parent
          && (
            (ts.isPropertyAccessExpression(parent) && parent.expression === node)
            || (ts.isElementAccessExpression(parent) && parent.expression === node)
          )
        const isHandledCallee = parent
          && (ts.isCallExpression(parent) || ts.isNewExpression(parent))
          && parent.expression === node

        if (node.text === 'process' && !isSafeProcessMemberBase && !isHandledMemberAccess) {
          addViolation('RAY_AST_BANNED_PROCESS_API', node, 'Aliasing or passing bare `process` is forbidden')
        } else if (CODEGEN_GLOBAL_NAMES.has(node.text) && !isHandledCallee) {
          addViolation('RAY_AST_DYNAMIC_CODEGEN', node, `Referencing ${node.text} is forbidden`)
        } else if ((node.text === 'require' || node.text === 'createRequire') && !isHandledCallee && !isHandledMemberAccess) {
          addViolation('RAY_AST_DYNAMIC_REQUIRE', node, `Referencing ${node.text} is forbidden`)
        } else if (node.text === 'Reflect' && !isHandledMemberAccess) {
          addViolation('RAY_AST_GLOBAL_ESCAPE', node, 'Referencing Reflect is forbidden')
        } else if (
          GLOBAL_OBJECT_NAMES.has(node.text)
          && !isHandledMemberAccess
          && (node.text !== 'self' || !hasLocalSelfBinding(ts, node))
        ) {
          addViolation('RAY_AST_GLOBAL_ESCAPE', node, `Referencing ${node.text} is forbidden`)
        }
      }

      ts.forEachChild(node, visit)
    }

    visit(sf)
  }

  const observedSorted = Object.freeze([...observedHostApis].sort((a, b) => a.localeCompare(b)))

  if (options.declaredPermissions !== undefined) {
    const allowedApis = new Set<string>(options.declaredPermissions.hostApis)
    for (const api of observedSorted) {
      if (!allowedApis.has(api)) {
        violations.push({
          code: 'RAY_AST_UNDECLARED_HOST_API',
          file: sortedFiles[0]?.path ?? 'index',
          line: 1,
          message: `Undeclared Host API "${api}" observed in plugin code (declared hostApis: [${[...allowedApis].join(', ')}])`,
        })
      }
    }
  }

  const astGateDigest = createHash('sha256')
    .update(canonicalGrowthJson({
      astGateVersion: RAY_HOTPLUG_AST_GATE_VERSION,
      files: fileDigests,
      observedHostApis: observedSorted,
    }), 'utf8')
    .digest('hex')

  if (violations.length > 0) {
    const first = violations[0]!
    return {
      ok: false,
      astGateVersion: RAY_HOTPLUG_AST_GATE_VERSION,
      astGateDigest,
      observedHostApis: observedSorted,
      violations: Object.freeze(violations),
      reason: `${first.code}: ${first.file}:${first.line}: ${first.message}`,
    }
  }

  return {
    ok: true,
    astGateVersion: RAY_HOTPLUG_AST_GATE_VERSION,
    astGateDigest,
    observedHostApis: observedSorted,
    violations: Object.freeze([]),
  }
}
