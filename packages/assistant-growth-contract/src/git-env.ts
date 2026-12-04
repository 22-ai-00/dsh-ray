export const HARDENED_GIT_ENV_DEFAULTS: Readonly<Record<string, string>> = Object.freeze({
  LANG: 'C',
  LC_ALL: 'C',
  GIT_CONFIG_NOSYSTEM: '1',
  GIT_CONFIG_GLOBAL: '/dev/null',
  GIT_CONFIG_SYSTEM: '/dev/null',
  GIT_CONFIG_COUNT: '0',
  GIT_ATTR_NOSYSTEM: '1',
  GIT_NO_REPLACE_OBJECTS: '1',
  GIT_NO_LAZY_FETCH: '1',
  GIT_LFS_SKIP_SMUDGE: '1',
  GIT_TERMINAL_PROMPT: '0',
  GCM_INTERACTIVE: 'never',
  GIT_OPTIONAL_LOCKS: '0',
})

export const ALLOWED_GIT_ENV_OVERRIDES: ReadonlySet<string> = new Set([
  'GIT_INDEX_FILE',
  'GIT_AUTHOR_NAME',
  'GIT_AUTHOR_EMAIL',
  'GIT_AUTHOR_DATE',
  'GIT_COMMITTER_NAME',
  'GIT_COMMITTER_EMAIL',
  'GIT_COMMITTER_DATE',
  'GIT_ALLOW_PROTOCOL',
  'GIT_MERGE_AUTOEDIT',
  'GIT_SSL_CAINFO',
  'GIT_SSL_CAPATH',
])

export function stripInheritedGitEnv(
  baseEnv: NodeJS.ProcessEnv | Readonly<Record<string, string | undefined>> = {},
): Record<string, string> {
  const clean: Record<string, string> = {}
  for (const [key, value] of Object.entries(baseEnv)) {
    if (!key || key.includes('=') || key.includes('\0')) continue
    if (typeof value !== 'string' || value.includes('\0')) continue
    const upper = key.toUpperCase()
    if (upper.startsWith('GIT_') || upper === 'GCM_INTERACTIVE') continue
    clean[key] = value
  }
  return clean
}

export interface BuildSanitizedGitEnvOptions {
  /** Intentional caller overrides; only keys in ALLOWED_GIT_ENV_OVERRIDES are accepted (throws on disallowed GIT_* keys like GIT_DIR/GIT_WORK_TREE/GIT_SSH_COMMAND). */
  readonly allowlistOverrides?: Readonly<Record<string, string | undefined>> | undefined
  /** Set false only for interactive owner CLI commands (e.g. `program-update`) that intentionally use ~/.gitconfig or terminal prompts. Defaults to true. */
  readonly includeHardenedDefaults?: boolean | undefined
  readonly platform?: NodeJS.Platform | undefined
}

export function buildSanitizedGitEnv(
  baseEnv: NodeJS.ProcessEnv | Readonly<Record<string, string | undefined>> = {},
  options: BuildSanitizedGitEnvOptions = {},
): Record<string, string> {
  const out = stripInheritedGitEnv(baseEnv)
  if (options.includeHardenedDefaults !== false) {
    Object.assign(out, HARDENED_GIT_ENV_DEFAULTS)
    if ((options.platform ?? process.platform) !== 'win32') {
      out.GIT_ASKPASS = '/bin/false'
    }
  }
  if (options.allowlistOverrides) {
    for (const [key, value] of Object.entries(options.allowlistOverrides)) {
      if (value === undefined) continue
      if (!key || key.includes('=') || key.includes('\0')) {
        throw new Error(`invalid Git environment override key: ${key}`)
      }
      if (value.includes('\0')) {
        throw new Error(`git env override ${key} contains NUL byte`)
      }
      const upper = key.toUpperCase()
      if ((upper.startsWith('GIT_') || upper === 'GCM_INTERACTIVE') && !ALLOWED_GIT_ENV_OVERRIDES.has(key)) {
        throw new Error(`disallowed Git environment override: ${key}`)
      }
      out[key] = value
    }
  }
  return out
}

export interface BuildGitConfigNeutralizationOptions {
  /** Repo-local config keys (case-insensitive normalized `section.var`, `section.*.var`, or exact key) that must cause fail-closed rejection if present. */
  readonly rejectLocalKeys?: readonly string[] | undefined
}

/**
 * Parse `git config --local --null --get-regexp` output and emit `-c` override
 * arguments that neutralize repo-local `filter.<name>.(clean|smudge|process)`,
 * `filter.<name>.required=false`, `diff.external`, and `diff.<name>.(command|textconv)`.
 * Fails closed if any dangerous key contains `=`, NUL, or CR/LF (which `-c key=val` cannot safely represent)
 * or matches `options.rejectLocalKeys`.
 */
export function buildGitConfigNeutralizationArgs(
  nullDelimitedOutput: string,
  options: BuildGitConfigNeutralizationOptions = {},
): string[] {
  const rejectSet = new Set((options.rejectLocalKeys ?? []).map(key => key.toLowerCase()))
  const neutralizedKeys = new Set<string>()
  const filterNames = new Set<string>()
  const args: string[] = []

  const assertSafeConfigKey = (key: string): void => {
    if (!key || key.includes('=') || key.includes('\0') || key.includes('\r') || key.includes('\n')) {
      throw new Error(`unsafe local Git config key cannot be safely neutralized: ${JSON.stringify(key)}`)
    }
  }

  for (const record of nullDelimitedOutput.split('\0')) {
    if (record === '') continue
    const newline = record.indexOf('\n')
    const key = newline === -1 ? record : record.slice(0, newline)
    if (!key) continue

    const firstDot = key.indexOf('.')
    const lastDot = key.lastIndexOf('.')
    if (firstDot <= 0) continue

    const section = key.slice(0, firstDot).toLowerCase()
    const variable = key.slice(lastDot + 1).toLowerCase()
    const normalizedSimpleKey = `${section}.${variable}`
    const wildcardSubsectionKey = firstDot < lastDot ? `${section}.*.${variable}` : normalizedSimpleKey

    if (
      rejectSet.has(key.toLowerCase())
      || ((firstDot === lastDot || section === 'credential') && rejectSet.has(normalizedSimpleKey))
      || rejectSet.has(wildcardSubsectionKey)
    ) {
      throw new Error(`disallowed local Git config key: ${key}`)
    }

    if (section === 'diff' && firstDot === lastDot && variable === 'external') {
      assertSafeConfigKey(key)
      if (!neutralizedKeys.has('diff.external')) {
        neutralizedKeys.add('diff.external')
        args.push('-c', 'diff.external=')
      }
      continue
    }

    if (section === 'diff' && firstDot < lastDot && (variable === 'command' || variable === 'textconv')) {
      assertSafeConfigKey(key)
      if (!neutralizedKeys.has(key)) {
        neutralizedKeys.add(key)
        args.push('-c', `${key}=`)
      }
      continue
    }

    if (section === 'filter' && firstDot < lastDot
      && (variable === 'clean' || variable === 'smudge' || variable === 'process' || variable === 'required')) {
      assertSafeConfigKey(key)
      const filterName = key.slice(firstDot + 1, lastDot)
      filterNames.add(filterName)
      if (variable !== 'required' && !neutralizedKeys.has(key)) {
        neutralizedKeys.add(key)
        args.push('-c', `${key}=`)
      }
    }
  }

  for (const filterName of filterNames) {
    const requiredKey = `filter.${filterName}.required`
    assertSafeConfigKey(requiredKey)
    if (!neutralizedKeys.has(requiredKey)) {
      neutralizedKeys.add(requiredKey)
      args.push('-c', `${requiredKey}=false`)
    }
  }

  return args
}
