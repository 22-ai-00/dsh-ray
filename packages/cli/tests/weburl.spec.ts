import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import type { CommandResult, CommandRunner } from '../src/run.ts'
import { extractWebUrlFromText, formatWebUrlResult, resolveManagedWebUrl, waitForManagedWebUrl } from '../src/weburl.ts'

describe('extractWebUrlFromText', () => {
  test('从 dsh web 行提取带 token 的完整 URL', () => {
    const text = '启动中...\ndsh web: http://127.0.0.1:43210/?token=eyJhbGciOiJIUzI1NiJ9.abc.def\nready'
    expect(extractWebUrlFromText(text)).toBe('http://127.0.0.1:43210/?token=eyJhbGciOiJIUzI1NiJ9.abc.def')
  })

  test('多行时取最后一次启动输出的 URL（token 随重启变化）', () => {
    const text = [
      'dsh web: http://127.0.0.1:1111/?token=OLD',
      'some log',
      'dsh web: http://127.0.0.1:22222/?token=NEW',
    ].join('\n')
    expect(extractWebUrlFromText(text)).toBe('http://127.0.0.1:22222/?token=NEW')
  })

  test('缺 token / 格式异常：只要 http(s) URL 行就提取，不要求 token', () => {
    // 裸 URL 也提取；token 缺失不影响提取本身（URL 完整性由 DSH 输出保证）
    expect(extractWebUrlFromText('dsh web: http://127.0.0.1:8080\n')).toBe('http://127.0.0.1:8080')
  })

  test('没有匹配返回 undefined', () => {
    expect(extractWebUrlFromText('只有普通日志，没有 dsh web 行\n')).toBeUndefined()
    expect(extractWebUrlFromText('')).toBeUndefined()
  })
})

describe('resolveManagedWebUrl', () => {
  const roots: string[] = []
  afterEach(async () => {
    await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
  })
  const quietRunner: CommandRunner = () => ({ status: 0, stdout: '', stderr: '' } satisfies CommandResult)

  test('服务未注册时给出指引，不报错也不暴露 URL', async () => {
    const entry = await resolveManagedWebUrl('linux', '/home/u', '/home/u/.dsh', 'web', quietRunner)
    expect(entry.url).toBeUndefined()
    expect(entry.errors).toEqual([])
    expect(entry.notice).toMatch(/尚未注册/)
  })

  test('不支持的平台：按未注册处理，给出指引而非错误', async () => {
    const entry = await resolveManagedWebUrl('win32', '/h', '/h/.dsh', 'web', quietRunner)
    expect(entry.url).toBeUndefined()
    expect(entry.errors).toEqual([])
    expect(entry.notice).toMatch(/尚未注册|常驻服务/)
  })

  test('formatWebUrlResult：有 URL 时打印 URL 与来源，notice/error 分别成行且不重复 profile 前缀', () => {
    const out = formatWebUrlResult([
      { profile: 'web', url: 'http://127.0.0.1:1/?token=x', source: 'journalctl --user -u dsh-profile-web.service', notice: 'web：受管服务当前状态为「failed」', errors: [] },
      { profile: 'lark', notice: '未运行', errors: [] },
      { profile: 'bad', errors: ['boom', 'bad：已带前缀错误'] },
    ])
    expect(out).toContain('web：http://127.0.0.1:1/?token=x')
    expect(out).toContain('web：受管服务当前状态为「failed」')
    expect(out).not.toContain('web：web：')
    expect(out).toContain('lark：未运行')
    expect(out).toContain('bad：! boom')
    expect(out).toContain('bad：! 已带前缀错误')
    expect(out).not.toContain('bad：! bad：')
  })

  test('Linux failed 服务在有/无日志 URL 时均不重复 profile 前缀或输出矛盾提示', async () => {
    const home = await mkdtemp(join(tmpdir(), 'dsh-weburl-'))
    roots.push(home)
    const unitDir = join(home, '.config', 'systemd', 'user')
    await mkdir(unitDir, { recursive: true })
    await writeFile(
      join(unitDir, 'dsh-profile-web.service'),
      '[Unit]\nDescription=DeepSeek Harness profile web\n[Service]\nExecStart="/usr/bin/node" "/usr/bin/dsh" --profile web --no-open\n',
    )

    const active = await resolveManagedWebUrl('linux', home, join(home, '.dsh'), 'web', (cmd) => (
      cmd === 'systemctl'
        ? { status: 0, stdout: 'active\n', stderr: '' }
        : { status: 0, stdout: 'dsh web: http://127.0.0.1:3080/?token=live\n', stderr: '' }
    ))
    expect(active.serviceActive).toBe(true)
    expect(active.url).toBe('http://127.0.0.1:3080/?token=live')
    expect(active.notice).toBeUndefined()

    const withUrl = await resolveManagedWebUrl('linux', home, join(home, '.dsh'), 'web', (cmd) => (
      cmd === 'systemctl'
        ? { status: 3, stdout: 'failed\n', stderr: '' }
        : { status: 0, stdout: 'dsh web: http://127.0.0.1:3080/?token=abc\n', stderr: '' }
    ))
    expect(withUrl.serviceActive).toBe(false)
    expect(withUrl.url).toBe('http://127.0.0.1:3080/?token=abc')
    const formattedWithUrl = formatWebUrlResult([withUrl])
    expect(formattedWithUrl).toContain('web：受管服务当前状态为「failed」')
    expect(formattedWithUrl).toContain('上面是日志中最近一次的 URL，重启后会变化。')
    expect(formattedWithUrl).not.toContain('下面是日志中最近一次的 URL')
    expect(formattedWithUrl.indexOf('http://127.0.0.1:3080/?token=abc')).toBeLessThan(
      formattedWithUrl.indexOf('上面是日志中最近一次的 URL'),
    )
    expect(formattedWithUrl).not.toContain('web：web：')

    const withoutUrl = await resolveManagedWebUrl('linux', home, join(home, '.dsh'), 'web', (cmd) => (
      cmd === 'systemctl'
        ? { status: 3, stdout: 'failed\n', stderr: '' }
        : { status: 0, stdout: 'no url yet\n', stderr: '' }
    ))
    expect(withoutUrl.serviceActive).toBe(false)
    expect(withoutUrl.url).toBeUndefined()
    expect(withoutUrl.notice).not.toContain('面是日志中最近一次的 URL')
    expect(withoutUrl.notice).not.toContain('服务可能仍在启动')
    expect(withoutUrl.notice?.match(/web：/g) ?? []).toHaveLength(1)
    expect(formatWebUrlResult([withoutUrl])).not.toContain('web：web：')
  })

  test('waitForManagedWebUrl：在等待窗口内轮询直到出现 live URL，并在报错时立即中止', async () => {
    let calls = 0
    const ready = await waitForManagedWebUrl('linux', '/h', '/h/.dsh', 'web', {
      waitMs: 500,
      pollIntervalMs: 25,
      sleep: async () => {},
      resolve: async () => {
        calls += 1
        return calls < 3
          ? { profile: 'web', notice: 'starting', errors: [] }
          : { profile: 'web', url: 'http://127.0.0.1:3080/?token=ready', source: 'journal', errors: [] }
      },
    })
    expect(calls).toBe(3)
    expect(ready.url).toBe('http://127.0.0.1:3080/?token=ready')

    let failCalls = 0
    const failed = await waitForManagedWebUrl('linux', '/h', '/h/.dsh', 'web', {
      waitMs: 500,
      sleep: async () => {},
      resolve: async () => {
        failCalls += 1
        return { profile: 'web', errors: ['systemd failed'] }
      },
    })
    expect(failCalls).toBe(1)
    expect(failed.errors).toEqual(['systemd failed'])
  })
})
