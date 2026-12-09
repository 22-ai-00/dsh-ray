import { Client } from '@larksuiteoapi/node-sdk'
import { describe, expect, test, vi } from 'vitest'
import { OfficialLarkTransport } from '../src/sdk.ts'
import {
  DEAD_PRESET_SLASH_COMMANDS,
  getCanonicalLarkSlashCommandSpecs,
  reconcileLarkSlashCommands,
} from '../src/slash-commands.ts'
import {
  LarkTransportError,
  type LarkSlashCommandItem,
  type LarkSlashCommandSpec,
  type LarkTransport,
  type LarkTransportHandlers,
} from '../src/types.ts'

function createStatefulSlashCommandTransport(initial: readonly LarkSlashCommandItem[] = []): {
  transport: LarkTransport
  items: Map<string, LarkSlashCommandItem>
  calls: { list: number; create: string[]; update: string[]; delete: string[] }
} {
  const items = new Map<string, LarkSlashCommandItem>()
  for (const item of initial) items.set(item.commandId, item)
  let seq = 100
  const calls = { list: 0, create: [] as string[], update: [] as string[], delete: [] as string[] }
  const transport: LarkTransport = {
    subscribe: (_handlers: LarkTransportHandlers) => () => {},
    connect: async () => {},
    disconnect: async () => {},
    addReaction: async () => 'r1',
    createProgress: async () => ({ cotId: 'cot', messageId: 'om_cot' }),
    writeProgress: async () => {},
    send: async () => ({ messageId: 'om_sent' }),
    listSlashCommands: async () => {
      calls.list += 1
      return [...items.values()]
    },
    createSlashCommand: async spec => {
      calls.create.push(spec.command)
      seq += 1
      const created: LarkSlashCommandItem = {
        commandId: `cmd_${seq}`,
        command: spec.command,
        description: {
          defaultValue: spec.description,
          ...(spec.i18n === undefined ? {} : { i18n: spec.i18n }),
        },
        iconKey: spec.iconKey ?? 'skill_outlined',
      }
      items.set(created.commandId, created)
      return created
    },
    updateSlashCommand: async (commandId, spec) => {
      const existing = items.get(commandId)
      if (existing === undefined) throw new LarkTransportError('format_error', 'missing command')
      calls.update.push(existing.command)
      items.set(commandId, {
        ...existing,
        description: {
          defaultValue: spec.description,
          ...(spec.i18n === undefined ? {} : { i18n: spec.i18n }),
        },
        ...(spec.iconKey === undefined ? {} : { iconKey: spec.iconKey }),
      })
    },
    deleteSlashCommand: async commandId => {
      const existing = items.get(commandId)
      if (existing !== undefined) calls.delete.push(existing.command)
      items.delete(commandId)
    },
  }
  return { transport, items, calls }
}

describe('OfficialLarkTransport app_slash_commands CRUD', () => {
  test('performs GET/POST/PATCH/DELETE against /open-apis/application/v7/app_slash_commands and validates inputs', async () => {
    const request = vi.spyOn(Client.prototype, 'request')
    const transport = new OfficialLarkTransport({
      appId: 'cli_0123456789abcdef',
      appSecret: 'secret',
      domain: 'feishu',
      handshakeTimeoutMs: 1_000,
      imageDownloadTimeoutMs: 1_000,
    })

    try {
      request.mockResolvedValueOnce({
        code: 0,
        data: {
          count: 1,
          items: [
            {
              command_id: '7676064534615821280',
              command: 'new',
              description: { default_value: '开始空白新会话，旧会话保留', i18n: { en_us: 'New session' } },
              icon: { icon_key: 'skill_outlined' },
            },
          ],
        },
      })
      const listed = await transport.listSlashCommands()
      expect(listed).toEqual([
        {
          commandId: '7676064534615821280',
          command: 'new',
          description: { defaultValue: '开始空白新会话，旧会话保留', i18n: { en_us: 'New session' } },
          iconKey: 'skill_outlined',
        },
      ])
      expect(request.mock.calls[0]?.[0]).toMatchObject({
        method: 'GET',
        url: '/open-apis/application/v7/app_slash_commands',
      })

      request.mockResolvedValueOnce({
        code: 0,
        data: {
          command_id: '7676999',
          command: 'workflow',
          description: { default_value: '保存或撤回工作流自动化证据' },
          icon: { icon_key: 'skill_outlined' },
        },
      })
      const created = await transport.createSlashCommand({
        command: 'workflow',
        description: '保存或撤回工作流自动化证据',
        iconKey: 'skill_outlined',
      })
      expect(created.commandId).toBe('7676999')
      expect(request.mock.calls[1]?.[0]).toMatchObject({
        method: 'POST',
        url: '/open-apis/application/v7/app_slash_commands',
        data: {
          command: 'workflow',
          description: { default_value: '保存或撤回工作流自动化证据' },
          icon: { icon_key: 'skill_outlined' },
        },
      })

      request.mockResolvedValueOnce({ code: 0, data: {} })
      await transport.updateSlashCommand('7676999', {
        description: '更新后的描述',
        i18n: { zh_cn: '更新后的描述' },
      })
      expect(request.mock.calls[2]?.[0]).toMatchObject({
        method: 'PATCH',
        url: '/open-apis/application/v7/app_slash_commands/7676999',
        data: {
          description: { default_value: '更新后的描述', i18n: { zh_cn: '更新后的描述' } },
        },
      })

      request.mockResolvedValueOnce({ code: 0, data: {} })
      await transport.deleteSlashCommand('7676064535911910374')
      expect(request.mock.calls[3]?.[0]).toMatchObject({
        method: 'DELETE',
        url: '/open-apis/application/v7/app_slash_commands/7676064535911910374',
      })

      request.mockResolvedValueOnce({ code: 99991672, msg: 'No permission' })
      await expect(transport.listSlashCommands()).rejects.toMatchObject({ code: 'permission_denied' })

      request.mockResolvedValueOnce({ code: 99991400, msg: 'rate limited' })
      await expect(transport.deleteSlashCommand('7676064535911910374')).rejects.toMatchObject({ code: 'rate_limited' })

      request.mockResolvedValueOnce({ code: 40000031, msg: 'invalid icon_key' })
      await expect(transport.createSlashCommand({
        command: 'veto',
        description: '推翻变更',
        iconKey: 'bad_icon',
      })).rejects.toMatchObject({ code: 'format_error' })

      await expect(transport.createSlashCommand({ command: '/bad', description: 'bad' })).rejects.toMatchObject({
        code: 'format_error',
      })
      await expect(transport.updateSlashCommand('../bad', { description: 'ok' })).rejects.toMatchObject({
        code: 'format_error',
      })

      const aborted = new AbortController()
      aborted.abort()
      await expect(transport.listSlashCommands(aborted.signal)).rejects.toMatchObject({ code: 'not_connected' })
    } finally {
      await transport.disconnect()
      request.mockRestore()
    }
  })
})

describe('reconcileLarkSlashCommands', () => {
  test('is strictly idempotent across repeated runs, excludes /new and /clear, and includes /config in M2', async () => {
    const { transport, items, calls } = createStatefulSlashCommandTransport()
    const desired = getCanonicalLarkSlashCommandSpecs()
    expect(desired).toHaveLength(14)
    expect(desired.some(item => item.command === 'config')).toBe(true)
    expect(desired.some(item => item.command === 'new' || item.command === 'clear')).toBe(false)

    const first = await reconcileLarkSlashCommands(transport, { desired })
    expect(first.status).toBe('reconciled')
    expect(first.created).toHaveLength(14)
    expect(first.updated).toEqual([])
    expect(first.deleted).toEqual([])
    expect(items.size).toBe(14)

    calls.create.length = 0
    calls.update.length = 0
    calls.delete.length = 0

    const second = await reconcileLarkSlashCommands(transport, { desired })
    expect(second.status).toBe('reconciled')
    expect(second.created).toEqual([])
    expect(second.updated).toEqual([])
    expect(second.deleted).toEqual([])
    expect(second.unchanged).toHaveLength(14)
    expect(calls.create).toEqual([])
    expect(calls.update).toEqual([])
    expect(calls.delete).toEqual([])
  })

  test('deletes dead preset shortcuts including stale /new and /clear, updates stale descriptions, creates missing active commands, and preserves compact', async () => {
    const initial: LarkSlashCommandItem[] = [
      ...[...DEAD_PRESET_SLASH_COMMANDS].map((command, idx) => ({
        commandId: `dead_${idx}`,
        command,
        description: { defaultValue: `dead ${command}` },
        iconKey: 'skill_outlined',
      })),
      {
        commandId: 'live_stop',
        command: 'stop',
        description: { defaultValue: '旧版停止描述' },
        iconKey: 'skill_outlined',
      },
      {
        commandId: 'live_help',
        command: 'help',
        description: { defaultValue: '显示当前实际可用命令' },
        iconKey: 'skill_outlined',
      },
      {
        commandId: 'live_compact',
        command: 'compact',
        description: { defaultValue: 'Compact older conversation history' },
        iconKey: 'skill_outlined',
      },
    ]
    const { transport, items } = createStatefulSlashCommandTransport(initial)

    const result = await reconcileLarkSlashCommands(transport)
    expect(result.status).toBe('reconciled')
    expect(new Set(result.deleted)).toEqual(DEAD_PRESET_SLASH_COMMANDS)
    expect(result.deleted).toContain('new')
    expect(result.deleted).toContain('clear')
    expect(result.updated).toEqual(['stop'])
    expect(result.unchanged).toEqual(['help'])
    expect(result.preserved).toEqual(['compact'])
    expect(result.created).toHaveLength(12)

    const liveCommands = new Set([...items.values()].map(item => item.command))
    for (const dead of DEAD_PRESET_SLASH_COMMANDS) {
      expect(liveCommands.has(dead)).toBe(false)
    }
    expect(liveCommands.has('new')).toBe(false)
    expect(liveCommands.has('clear')).toBe(false)
    expect(liveCommands.has('compact')).toBe(true)
    expect(liveCommands.has('config')).toBe(true)
    expect(liveCommands.has('workflow')).toBe(true)
    expect(liveCommands.has('veto')).toBe(true)
    expect(liveCommands.has('tickets')).toBe(true)
    expect(items.get('live_stop')?.description.defaultValue).toBe('停止当前任务，保留会话与上下文')
  })

  test('enforces the 100-command cap and degrades gracefully on unsupported, permission_denied, or offline errors', async () => {
    const bareTransport: LarkTransport = {
      subscribe: () => () => {},
      connect: async () => {},
      disconnect: async () => {},
      addReaction: async () => 'r1',
      createProgress: async () => ({ cotId: 'cot', messageId: 'om_cot' }),
      writeProgress: async () => {},
      send: async () => ({ messageId: 'om_sent' }),
    }
    await expect(reconcileLarkSlashCommands(bareTransport)).resolves.toMatchObject({
      status: 'skipped-unsupported',
    })

    const deniedTransport: LarkTransport = {
      ...bareTransport,
      listSlashCommands: async () => {
        throw new LarkTransportError('permission_denied', 'missing scope', undefined, 99991672)
      },
    }
    await expect(reconcileLarkSlashCommands(deniedTransport)).resolves.toMatchObject({
      status: 'skipped-permission-denied',
      errorCode: 'permission_denied',
    })

    const offlineTransport: LarkTransport = {
      ...bareTransport,
      listSlashCommands: async () => {
        throw new LarkTransportError('send_timeout', 'network unreachable')
      },
    }
    await expect(reconcileLarkSlashCommands(offlineTransport)).resolves.toMatchObject({
      status: 'failed',
      errorCode: 'send_timeout',
    })

    const ninetyNinePreserved: LarkSlashCommandItem[] = Array.from({ length: 99 }, (_, index) => ({
      commandId: `keep_${index}`,
      command: `keep_${index}`,
      description: { defaultValue: 'keep' },
    }))
    const { transport: cappedTransport } = createStatefulSlashCommandTransport(ninetyNinePreserved)
    const desired: LarkSlashCommandSpec[] = [
      { command: 'alpha', description: 'first' },
      { command: 'beta', description: 'second' },
    ]
    const cappedResult = await reconcileLarkSlashCommands(cappedTransport, {
      desired,
      pruneUnknown: false,
    })
    expect(cappedResult.status).toBe('reconciled')
    expect(cappedResult.created).toEqual(['alpha'])
    expect(cappedResult.skippedDueToCap).toEqual(['beta'])
  })
})
