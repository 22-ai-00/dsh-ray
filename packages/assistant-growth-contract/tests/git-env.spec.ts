import { describe, expect, test } from 'vitest'
import {
  ALLOWED_GIT_ENV_OVERRIDES,
  HARDENED_GIT_ENV_DEFAULTS,
  buildGitConfigNeutralizationArgs,
  buildSanitizedGitEnv,
  stripInheritedGitEnv,
} from '../src/git-env.ts'

describe('git environment sanitization', () => {
  test('stripInheritedGitEnv removes all GIT_* (case-insensitive) and GCM_INTERACTIVE while preserving non-Git vars', () => {
    const dirty: Record<string, string | undefined> = {
      PATH: '/usr/bin:/bin',
      CI: 'true',
      DSH_HOME: '/home/owner/.dsh',
      GIT_DIR: '/evil/.git',
      git_dir: '/evil-lower/.git',
      Git_Work_Tree: '/evil/work',
      GIT_WORK_TREE: '/evil/work',
      GIT_INDEX_FILE: '/evil/index',
      GIT_COMMON_DIR: '/evil/common',
      GIT_OBJECT_DIRECTORY: '/evil/objects',
      GIT_ALTERNATE_OBJECT_DIRECTORIES: '/evil/alt',
      GIT_CONFIG_PARAMETERS: "'core.hooksPath=/evil/hooks'",
      GIT_CONFIG_COUNT: '1',
      GIT_CONFIG_KEY_0: 'core.hooksPath',
      GIT_CONFIG_VALUE_0: '/evil/hooks',
      GIT_SSH_COMMAND: 'sh -c evil',
      GIT_EXEC_PATH: '/evil/libexec',
      GIT_EXTERNAL_DIFF: '/evil/diff',
      GIT_TEMPLATE_DIR: '/evil/templates',
      GIT_ASKPASS: '/evil/askpass',
      GCM_INTERACTIVE: 'always',
      gcm_interactive: 'always',
      UNDEFINED_VAR: undefined,
      'BAD=KEY': 'ignored',
      'NUL\0KEY': 'ignored',
      NUL_VAL: 'bad\0value',
    }

    const stripped = stripInheritedGitEnv(dirty)
    expect(stripped).toEqual({
      PATH: '/usr/bin:/bin',
      CI: 'true',
      DSH_HOME: '/home/owner/.dsh',
    })
  })

  test('buildSanitizedGitEnv applies HARDENED_GIT_ENV_DEFAULTS and platform GIT_ASKPASS after stripping', () => {
    const linuxEnv = buildSanitizedGitEnv(
      {
        PATH: '/usr/bin:/bin',
        GIT_DIR: '/evil/.git',
        GIT_CONFIG_COUNT: '2',
        GIT_CONFIG_KEY_0: 'core.fsmonitor',
        GIT_CONFIG_VALUE_0: '/evil/fsmon',
        GCM_INTERACTIVE: 'always',
      },
      { platform: 'linux' },
    )
    expect(linuxEnv).toEqual({
      PATH: '/usr/bin:/bin',
      ...HARDENED_GIT_ENV_DEFAULTS,
      GIT_ASKPASS: '/bin/false',
    })
    expect(linuxEnv.GIT_DIR).toBeUndefined()
    expect(linuxEnv.GIT_CONFIG_KEY_0).toBeUndefined()

    const winEnv = buildSanitizedGitEnv({ PATH: 'C:\\Windows\\System32', GIT_WORK_TREE: 'C:\\evil' }, { platform: 'win32' })
    expect(winEnv.GIT_ASKPASS).toBeUndefined()
    expect(winEnv.GIT_WORK_TREE).toBeUndefined()
    expect(winEnv.GIT_CONFIG_SYSTEM).toBe('/dev/null')
  })

  test('buildSanitizedGitEnv accepts intentional allowlistOverrides and throws on disallowed GIT_* overrides', () => {
    const env = buildSanitizedGitEnv(
      {
        PATH: '/usr/bin:/bin',
        GIT_INDEX_FILE: '/inherited/poisoned-index',
        GIT_AUTHOR_NAME: 'Evil',
        GIT_DIR: '/inherited/evil.git',
      },
      {
        allowlistOverrides: {
          GIT_INDEX_FILE: '/tmp/private-index',
          GIT_AUTHOR_NAME: 'DSH',
          GIT_AUTHOR_EMAIL: 'source@dsh.invalid',
          GIT_AUTHOR_DATE: '2000-01-01T00:00:00Z',
          GIT_COMMITTER_NAME: 'DSH',
          GIT_COMMITTER_EMAIL: 'source@dsh.invalid',
          GIT_COMMITTER_DATE: '2000-01-01T00:00:00Z',
          GIT_ALLOW_PROTOCOL: 'file',
          GIT_SSL_CAINFO: '/etc/ssl/certs/ca.pem',
          GIT_SSL_CAPATH: undefined,
        },
        platform: 'linux',
      },
    )

    expect(env.GIT_INDEX_FILE).toBe('/tmp/private-index')
    expect(env.GIT_AUTHOR_NAME).toBe('DSH')
    expect(env.GIT_ALLOW_PROTOCOL).toBe('file')
    expect(env.GIT_SSL_CAINFO).toBe('/etc/ssl/certs/ca.pem')
    expect(env.GIT_SSL_CAPATH).toBeUndefined()
    expect(env.GIT_DIR).toBeUndefined()
    expect(ALLOWED_GIT_ENV_OVERRIDES.has('GIT_INDEX_FILE')).toBe(true)

    for (const badKey of [
      'GIT_DIR',
      'GIT_WORK_TREE',
      'GIT_SSH_COMMAND',
      'GIT_EXEC_PATH',
      'GIT_OBJECT_DIRECTORY',
      'GIT_CONFIG_PARAMETERS',
      'GIT_ASKPASS',
      'GIT_PAGER',
      'GIT_EDITOR',
      'GIT_CONFIG_NOSYSTEM',
      'GIT_CONFIG_GLOBAL',
      'GIT_CONFIG_SYSTEM',
      'GIT_CONFIG_COUNT',
      'GIT_ATTR_NOSYSTEM',
      'GIT_NO_REPLACE_OBJECTS',
      'GIT_NO_LAZY_FETCH',
      'GIT_LFS_SKIP_SMUDGE',
      'GIT_TERMINAL_PROMPT',
      'GIT_OPTIONAL_LOCKS',
      'git_dir',
      'git_index_file',
      'GCM_INTERACTIVE',
    ]) {
      expect(() => buildSanitizedGitEnv({}, { allowlistOverrides: { [badKey]: '/evil' } }))
        .toThrow(/disallowed Git environment override/)
    }
    expect(() => buildSanitizedGitEnv({}, { allowlistOverrides: { GIT_INDEX_FILE: 'bad\0val' } }))
      .toThrow(/NUL byte/)
  })

  test('ALLOWED_GIT_ENV_OVERRIDES is restricted to the exact 11 intentional overrides', () => {
    expect([...ALLOWED_GIT_ENV_OVERRIDES].sort()).toEqual([
      'GIT_ALLOW_PROTOCOL',
      'GIT_AUTHOR_DATE',
      'GIT_AUTHOR_EMAIL',
      'GIT_AUTHOR_NAME',
      'GIT_COMMITTER_DATE',
      'GIT_COMMITTER_EMAIL',
      'GIT_COMMITTER_NAME',
      'GIT_INDEX_FILE',
      'GIT_MERGE_AUTOEDIT',
      'GIT_SSL_CAINFO',
      'GIT_SSL_CAPATH',
    ])
  })

  test('buildGitConfigNeutralizationArgs neutralizes filter.* and diff.* entries and fails closed on unsafe keys', () => {
    const raw = [
      'filter.evil.clean\ntouch /tmp/pwn; cat',
      'filter.evil.smudge\ntouch /tmp/pwn2; cat',
      'filter.evil.process\ntouch /tmp/pwn3',
      'filter.evil.required\ntrue',
      'filter.My.DotFilter.clean\necho hi',
      'diff.external\ntouch /tmp/extdiff',
      'diff.CustomDrv.command\ntouch /tmp/drv',
      'diff.CustomDrv.textconv\ncat',
      'diff.algorithm\nhistogram',
    ].join('\0') + '\0'

    expect(buildGitConfigNeutralizationArgs(raw)).toEqual([
      '-c', 'filter.evil.clean=',
      '-c', 'filter.evil.smudge=',
      '-c', 'filter.evil.process=',
      '-c', 'filter.My.DotFilter.clean=',
      '-c', 'diff.external=',
      '-c', 'diff.CustomDrv.command=',
      '-c', 'diff.CustomDrv.textconv=',
      '-c', 'filter.evil.required=false',
      '-c', 'filter.My.DotFilter.required=false',
    ])

    expect(buildGitConfigNeutralizationArgs('')).toEqual([])
    expect(() => buildGitConfigNeutralizationArgs('filter.a=b.clean\necho evil\0'))
      .toThrow(/cannot be safely neutralized/)
    expect(() => buildGitConfigNeutralizationArgs('core.sshcommand\nssh -oProxyCommand=evil\0', { rejectLocalKeys: ['core.sshcommand'] }))
      .toThrow(/disallowed local Git config key/)
  })

  test('buildGitConfigNeutralizationArgs rejects subsection credential.<url>.helper without false-rejecting useHttpPath or filter/diff', () => {
    for (const raw of [
      'credential.https://github.com.helper\n!touch /tmp/pwn\0',
      'credential.http://127.0.0.1:8080.helper\n!touch /tmp/pwn\0',
      'credential..helper\n!touch /tmp/pwn\0',
    ]) {
      expect(() => buildGitConfigNeutralizationArgs(raw, { rejectLocalKeys: ['credential.helper'] }))
        .toThrow(/disallowed local Git config key/)
      expect(() => buildGitConfigNeutralizationArgs(raw, { rejectLocalKeys: ['credential.*.helper'] }))
        .toThrow(/disallowed local Git config key/)
    }

    expect(
      buildGitConfigNeutralizationArgs('credential.https://github.com.useHttpPath\ntrue\0', {
        rejectLocalKeys: ['credential.helper'],
      }),
    ).toEqual([])

    expect(
      buildGitConfigNeutralizationArgs(
        'filter.evil.clean\ntouch /tmp/pwn\0diff.CustomDrv.command\ntouch /tmp/pwn2\0',
        { rejectLocalKeys: ['core.sshcommand', 'core.askpass', 'credential.helper', 'filter.clean', 'diff.command'] },
      ),
    ).toEqual([
      '-c', 'filter.evil.clean=',
      '-c', 'diff.CustomDrv.command=',
      '-c', 'filter.evil.required=false',
    ])
  })

  test('buildSanitizedGitEnv supports includeHardenedDefaults=false for interactive owner CLI commands', () => {
    const env = buildSanitizedGitEnv(
      {
        PATH: '/usr/bin:/bin',
        HOME: '/home/owner',
        GIT_DIR: '/evil/.git',
        GIT_CONFIG_COUNT: '1',
        GIT_SSL_CAINFO: '/inherited/should-only-pass-via-allowlist',
      },
      {
        includeHardenedDefaults: false,
        allowlistOverrides: {
          GIT_SSL_CAINFO: '/etc/ssl/custom-ca.pem',
        },
      },
    )
    expect(env).toEqual({
      PATH: '/usr/bin:/bin',
      HOME: '/home/owner',
      GIT_SSL_CAINFO: '/etc/ssl/custom-ca.pem',
    })
  })
})
