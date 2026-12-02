import type { CommandDescriptor } from '@deepseek-ai/dsh-commands'

export type DeliveryCommandCategory = 'session' | 'evolution'

export interface DeliveryCommandDescriptor {
  readonly name: string
  readonly aliases: readonly string[]
  readonly category: DeliveryCommandCategory
  readonly argsHint?: string
  readonly helpDescription: string
  readonly shortcutDescription: string
  readonly ownerOnly: boolean
  readonly dmOnly: boolean
  readonly zeroArgs: boolean
  readonly allowAttachments: boolean
}

export interface SafeNativeCommandDescriptor {
  readonly name: string
  readonly category: DeliveryCommandCategory
  readonly shortcutDescription: string
}

export interface LarkSlashCommandDescriptor {
  readonly name: string
  readonly description: string
}

export const DELIVERY_HELP_HEADER = '会话命令：' as const
export const DELIVERY_HELP_PRESET_HEADER = 'DSH / 当前 preset 命令：' as const

export const DELIVERY_COMMAND_CATEGORIES: Readonly<Record<DeliveryCommandCategory, string>> = Object.freeze({
  session: '会话与模型控制',
  evolution: '反馈、学习与演进控制',
})

/**
 * Canonical source of truth for active Delivery-owned slash commands.
 * Adding or updating an entry here updates `/help`, Lark Command Cards, and
 * Feishu `app_slash_commands` reconciliation together.
 */
export const DELIVERY_COMMAND_CATALOG: readonly DeliveryCommandDescriptor[] = Object.freeze([
  Object.freeze({
    name: 'new',
    aliases: Object.freeze(['clear']),
    category: 'session',
    helpDescription: '开始空白新会话，旧会话保留',
    shortcutDescription: '开始空白新会话，旧会话保留',
    ownerOnly: false,
    dmOnly: false,
    zeroArgs: true,
    allowAttachments: true,
  }),
  Object.freeze({
    name: 'stop',
    aliases: Object.freeze([]),
    category: 'session',
    helpDescription: '停止当前任务，保留会话与已完成上下文',
    shortcutDescription: '停止当前任务，保留会话与上下文',
    ownerOnly: false,
    dmOnly: false,
    zeroArgs: true,
    allowAttachments: true,
  }),
  Object.freeze({
    name: 'status',
    aliases: Object.freeze(['session']),
    category: 'session',
    helpDescription: '查看当前 session、上下文与模型',
    shortcutDescription: '查看当前会话状态、上下文与模型',
    ownerOnly: false,
    dmOnly: false,
    zeroArgs: true,
    allowAttachments: true,
  }),
  Object.freeze({
    name: 'model',
    aliases: Object.freeze([]),
    category: 'session',
    helpDescription: '查看或切换模型，上下文保留',
    shortcutDescription: '查看或切换本会话模型',
    ownerOnly: false,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: true,
  }),
  Object.freeze({
    name: 'permission',
    aliases: Object.freeze(['permissions']),
    category: 'session',
    helpDescription: '查看或切换运行权限（仅限 owner）',
    shortcutDescription: '查看或切换运行权限',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: true,
  }),
  Object.freeze({
    name: 'config',
    aliases: Object.freeze([]),
    category: 'session',
    argsHint: '[分类] [set 键=值]',
    helpDescription: '查看或交互式修改助手、飞书、模型路由与 Provider 密钥配置（仅限 owner）；不进入模型',
    shortcutDescription: '打开交互式参数配置卡片',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: false,
  }),
  Object.freeze({
    name: 'tickets',
    aliases: Object.freeze([]),
    category: 'session',
    helpDescription: '查看文鳐持久后台 Worker 工单状态（仅限 owner）；不进入模型',
    shortcutDescription: '查看持久后台 Worker 工单状态',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: true,
    allowAttachments: true,
  }),
  Object.freeze({
    name: 'help',
    aliases: Object.freeze([]),
    category: 'session',
    helpDescription: '显示当前实际可用命令',
    shortcutDescription: '显示当前实际可用命令',
    ownerOnly: false,
    dmOnly: false,
    zeroArgs: true,
    allowAttachments: true,
  }),
  Object.freeze({
    name: 'feedback',
    aliases: Object.freeze([]),
    category: 'evolution',
    helpDescription: '提交结构化偏好；回复任务结果可记录 achieved/partial/not-achieved；不进入模型',
    shortcutDescription: '提交偏好或回复记录任务结果反馈',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: false,
  }),
  Object.freeze({
    name: 'workflow',
    aliases: Object.freeze([]),
    category: 'evolution',
    helpDescription: '将已完成任务保存为可审批自动化或撤回工作流证据（仅限 owner）；不进入模型',
    shortcutDescription: '保存或撤回工作流自动化证据',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: false,
  }),
  Object.freeze({
    name: 'learning',
    aliases: Object.freeze([]),
    category: 'evolution',
    helpDescription: '查看、导出、暂停、恢复或清除当前 scope 的偏好学习；不进入模型',
    shortcutDescription: '查看或管理偏好学习与成长指标',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: false,
  }),
  Object.freeze({
    name: 'autonomy',
    aliases: Object.freeze([]),
    category: 'evolution',
    helpDescription: '开启、关闭或升级整体助手自迭代能力；不进入模型',
    shortcutDescription: '开启、关闭或升级自迭代能力',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: false,
  }),
  Object.freeze({
    name: 'update',
    aliases: Object.freeze(['upgrade']),
    category: 'evolution',
    helpDescription: '在后台升级整体助手并自动重启恢复（仅限 owner）；不进入模型',
    shortcutDescription: '后台升级整体助手并自动重启恢复',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: true,
    allowAttachments: false,
  }),
  Object.freeze({
    name: 'veto',
    aliases: Object.freeze([]),
    category: 'evolution',
    argsHint: '[条目ID] [原因]',
    helpDescription: '立即推翻并回滚最近一次自主演化或能力变更（仅限 owner）；下一轮生效',
    shortcutDescription: '推翻并回滚最近一次自主演化变更',
    ownerOnly: true,
    dmOnly: false,
    zeroArgs: false,
    allowAttachments: false,
  }),
  Object.freeze({
    name: 'version',
    aliases: Object.freeze([]),
    category: 'evolution',
    helpDescription: '查看当前助手、Host、插件版本与自迭代演进统计；不进入模型',
    shortcutDescription: '查看助手版本、插件与演进统计',
    ownerOnly: false,
    dmOnly: false,
    zeroArgs: true,
    allowAttachments: false,
  }),
])

export const SAFE_NATIVE_COMMAND_CATALOG: readonly SafeNativeCommandDescriptor[] = Object.freeze([
  Object.freeze({
    name: 'compact',
    category: 'session',
    shortcutDescription: '压缩整理较早的对话上下文',
  }),
])

export const SAFE_NATIVE_COMMANDS: ReadonlySet<string> = new Set(
  SAFE_NATIVE_COMMAND_CATALOG.map(entry => entry.name),
)

const DESCRIPTOR_BY_TOKEN = new Map<string, DeliveryCommandDescriptor>()
for (const descriptor of DELIVERY_COMMAND_CATALOG) {
  DESCRIPTOR_BY_TOKEN.set(descriptor.name, descriptor)
  for (const alias of descriptor.aliases) {
    DESCRIPTOR_BY_TOKEN.set(alias, descriptor)
  }
}

export function findDeliveryCommandDescriptor(nameOrAlias: string): DeliveryCommandDescriptor | undefined {
  const normalized = nameOrAlias.trim().replace(/^\//u, '').toLowerCase()
  if (normalized === '') return undefined
  return DESCRIPTOR_BY_TOKEN.get(normalized)
}

export function formatDeliveryCommandPlainUsage(cmd: DeliveryCommandDescriptor): string {
  const aliasPart = cmd.aliases.length > 0
    ? `（${cmd.aliases.map(alias => `/${alias}`).join('、')}）`
    : ''
  const argsPart = cmd.argsHint !== undefined && cmd.argsHint.length > 0 ? ` ${cmd.argsHint}` : ''
  return `/${cmd.name}${aliasPart}${argsPart}`
}

export function formatDeliveryCommandCardMarkdown(cmd: DeliveryCommandDescriptor): string {
  const aliasPart = cmd.aliases.length > 0
    ? `（${cmd.aliases.map(alias => `\`/${alias}\``).join('、')}）`
    : ''
  const argsPart = cmd.argsHint !== undefined && cmd.argsHint.length > 0 ? ` \`${cmd.argsHint}\`` : ''
  return `\`/${cmd.name}\`${aliasPart}${argsPart}：${cmd.helpDescription}`
}

export function formatDeliverySessionHelp(native: readonly CommandDescriptor[]): string {
  const lines = [
    DELIVERY_HELP_HEADER,
    ...DELIVERY_COMMAND_CATALOG.map(cmd => `- ${formatDeliveryCommandPlainUsage(cmd)}：${cmd.helpDescription}`),
  ]
  const visible = native.filter(command => SAFE_NATIVE_COMMANDS.has(command.name))
  if (visible.length > 0) {
    lines.push('', DELIVERY_HELP_PRESET_HEADER)
    for (const command of visible) {
      lines.push(`- /${command.name}：${command.description}`)
    }
  }
  return lines.join('\n')
}

export function listLarkSlashCommandSpecs(options?: Readonly<{
  activeNativeCommandNames?: Iterable<string>
}>): readonly LarkSlashCommandDescriptor[] {
  const specs: LarkSlashCommandDescriptor[] = DELIVERY_COMMAND_CATALOG.map(cmd => Object.freeze({
    name: cmd.name,
    description: cmd.shortcutDescription,
  }))
  if (options?.activeNativeCommandNames !== undefined) {
    const activeSet = new Set(options.activeNativeCommandNames)
    for (const nativeCmd of SAFE_NATIVE_COMMAND_CATALOG) {
      if (activeSet.has(nativeCmd.name)) {
        specs.push(Object.freeze({
          name: nativeCmd.name,
          description: nativeCmd.shortcutDescription,
        }))
      }
    }
  }
  return Object.freeze(specs)
}
