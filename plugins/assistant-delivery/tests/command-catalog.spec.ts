import { describe, expect, test } from 'vitest'
import {
  DELIVERY_COMMAND_CATALOG,
  DELIVERY_COMMAND_CATEGORIES,
  DELIVERY_HELP_HEADER,
  DELIVERY_HELP_PRESET_HEADER,
  SAFE_NATIVE_COMMAND_CATALOG,
  SAFE_NATIVE_COMMANDS,
  findDeliveryCommandDescriptor,
  formatDeliveryCommandCardMarkdown,
  formatDeliveryCommandPlainUsage,
  formatDeliverySessionHelp,
  listLarkSlashCommandSpecs,
} from '../src/command-catalog.js'

describe('Delivery canonical command catalog', () => {
  test('defines all 14 active M2 Delivery commands including /config without /new, /clear, or dead shortcuts', () => {
    const names = DELIVERY_COMMAND_CATALOG.map(entry => entry.name)
    expect(names).toEqual([
      'stop',
      'status',
      'model',
      'permission',
      'config',
      'tickets',
      'help',
      'feedback',
      'workflow',
      'learning',
      'autonomy',
      'update',
      'veto',
      'version',
    ])

    const seenTokens = new Set<string>()
    for (const entry of DELIVERY_COMMAND_CATALOG) {
      expect(entry.helpDescription.trim().length).toBeGreaterThan(0)
      expect(entry.shortcutDescription.trim().length).toBeGreaterThan(0)
      expect(DELIVERY_COMMAND_CATEGORIES[entry.category]).toBeTypeOf('string')
      expect(seenTokens.has(entry.name)).toBe(false)
      seenTokens.add(entry.name)
      for (const alias of entry.aliases) {
        expect(seenTokens.has(alias)).toBe(false)
        seenTokens.add(alias)
      }
    }

    for (const dead of ['new', 'clear', 'sessions', 'cd', 'ws', 'get', 'goal', 'plan']) {
      expect(seenTokens.has(dead)).toBe(false)
      expect(findDeliveryCommandDescriptor(dead)).toBeUndefined()
    }
    expect(findDeliveryCommandDescriptor('config')?.ownerOnly).toBe(true)
  })

  test('resolves primary names and aliases case-insensitively with optional leading slash', () => {
    expect(findDeliveryCommandDescriptor('new')).toBeUndefined()
    expect(findDeliveryCommandDescriptor('/CLEAR')).toBeUndefined()
    expect(findDeliveryCommandDescriptor('stop')?.name).toBe('stop')
    expect(findDeliveryCommandDescriptor('session')?.name).toBe('status')
    expect(findDeliveryCommandDescriptor('/permissions')?.name).toBe('permission')
    expect(findDeliveryCommandDescriptor('UPGRADE')?.name).toBe('update')
    expect(findDeliveryCommandDescriptor('workflow')?.name).toBe('workflow')
    expect(findDeliveryCommandDescriptor('veto')?.name).toBe('veto')
    expect(findDeliveryCommandDescriptor('tickets')?.name).toBe('tickets')
    expect(findDeliveryCommandDescriptor('   ')).toBeUndefined()
  })

  test('renders plain /help and card markdown lines consistently from canonical entries', () => {
    const plainWithoutNative = formatDeliverySessionHelp([])
    expect(plainWithoutNative.startsWith(`${DELIVERY_HELP_HEADER}\n- /stop`)).toBe(true)
    expect(plainWithoutNative).not.toContain('/new')
    expect(plainWithoutNative).not.toContain('/clear')
    expect(plainWithoutNative).not.toContain(DELIVERY_HELP_PRESET_HEADER)
    for (const entry of DELIVERY_COMMAND_CATALOG) {
      expect(plainWithoutNative).toContain(`- ${formatDeliveryCommandPlainUsage(entry)}：${entry.helpDescription}`)
      expect(formatDeliveryCommandCardMarkdown(entry)).toContain(`\`/${entry.name}\``)
    }

    const plainWithNative = formatDeliverySessionHelp([
      { name: 'compact', description: 'Compact older conversation history' },
      { name: 'plan', description: 'Plan mode should stay hidden' },
    ])
    expect(plainWithNative).toContain(`\n\n${DELIVERY_HELP_PRESET_HEADER}\n- /compact：Compact older conversation history`)
    expect(plainWithNative).not.toContain('/plan')
    expect(SAFE_NATIVE_COMMANDS.has('compact')).toBe(true)
    expect(SAFE_NATIVE_COMMAND_CATALOG.map(entry => entry.name)).toEqual(['compact'])
  })

  test('produces deduplicated Lark slash command specs and includes compact only when active', () => {
    const baseSpecs = listLarkSlashCommandSpecs()
    expect(baseSpecs).toHaveLength(14)
    expect(baseSpecs.find(spec => spec.name === 'stop')?.description).toBe('停止当前任务，保留会话与上下文')
    expect(baseSpecs.some(spec => spec.name === 'config')).toBe(true)
    expect(baseSpecs.some(spec => spec.name === 'workflow')).toBe(true)
    expect(baseSpecs.some(spec => spec.name === 'veto')).toBe(true)
    expect(baseSpecs.some(spec => spec.name === 'tickets')).toBe(true)
    expect(baseSpecs.some(spec => ['new', 'clear', 'session', 'permissions', 'upgrade', 'compact', 'sessions', 'plan'].includes(spec.name))).toBe(false)

    const withCompact = listLarkSlashCommandSpecs({
      activeNativeCommandNames: ['compact', 'plan'],
    })
    expect(withCompact.map(spec => spec.name)).toContain('compact')
    expect(withCompact.map(spec => spec.name)).not.toContain('plan')
  })
})
