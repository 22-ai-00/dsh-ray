import { useCallback, useEffect, useState } from 'react'
import { jsx, jsxs } from 'react/jsx-runtime'
import {
  TYPERT_REMOTE,
  type BrowserVaultCloseSessionResult,
  type BrowserVaultDeleteResult,
  type BrowserVaultFeishuCardReceipt,
  type BrowserVaultSiteSummary,
  type BrowserVaultSiteWriteResult,
  type BrowserVaultStatus,
} from './typert.js'

export const inject = ['remote', 'slots']

export type RemoteResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error?: { readonly code?: string; readonly message?: string } }

export interface BrowserVaultRemote {
  status(): Promise<RemoteResult<BrowserVaultStatus>>
  listSites(): Promise<RemoteResult<readonly BrowserVaultSiteSummary[]>>
  upsertSite(
    siteId: string,
    label: string,
    loginUrl: string,
    username: string,
    password: string,
    totpSecret: string,
    clearTotp: boolean,
    secondaryIdentifier: string,
    notes: string,
  ): Promise<RemoteResult<BrowserVaultSiteWriteResult>>
  deleteSite(siteId: string): Promise<RemoteResult<BrowserVaultDeleteResult>>
  importStorageState(
    siteId: string,
    label: string,
    loginUrl: string,
    username: string,
    storageStateJson: string,
  ): Promise<RemoteResult<BrowserVaultSiteWriteResult>>
  sendFeishuBlindCard(
    siteId: string,
    label: string,
    loginUrl: string,
    usernameHint: string,
    secondaryIdentifierHint: string,
  ): Promise<RemoteResult<BrowserVaultFeishuCardReceipt>>
  closeSession(siteId: string): Promise<RemoteResult<BrowserVaultCloseSessionResult>>
}

interface LocaleServiceLike {
  getLocale?(): Readonly<{ active?: string }>
  getSnapshot?(): Readonly<{ active?: string; revision?: number }>
  subscribe?(fn: () => void): () => void
  register?(ns: string, locale: string, dict: Record<string, string>): () => void
  bind?(ns: string): (key: string) => string
}

interface SlotRuntime {
  readonly remote: Readonly<{ browserVault: BrowserVaultRemote }>
  readonly slots: {
    inject(name: string, factory: () => unknown): () => void
    register(options: unknown, component: unknown): () => void
  }
}

interface ClientContext {
  readonly remote: {
    readonly $mount: (value: unknown) => Promise<() => Promise<void>>
  }
  readonly get?: <T>(name: string) => T | undefined
  inject(dependencies: readonly string[], callback: (runtime: SlotRuntime) => unknown): { dispose(): Promise<void> }
}

export const LOCALE_NS = 'rayBrowserVault'

export const DICT_EN: Readonly<Record<string, string>> = Object.freeze({
  navLabel: 'Browser Vault',
  title: 'Ray Browser Vault',
  subtitle: 'Double-blind site credentials and persistent Playwright browser sessions.',
  securityNotice: 'Secrets (passwords, TOTP seeds, and cookies) are written directly to Host ctx.credentials and never enter LLM context, chat logs, or ~/.ray.',
  statusCard: 'Runtime status',
  credentialsHost: 'Host credentials',
  feishuChannel: 'Feishu blind card',
  chromiumBinary: 'Chromium binary',
  profilesRoot: 'Profiles directory',
  ready: 'Ready',
  unavailable: 'Unavailable',
  found: 'Found',
  missing: 'Missing',
  refresh: 'Refresh',
  presetsTitle: 'Quick site presets',
  presetX: 'X (x.com)',
  presetGithub: 'GitHub',
  presetCustom: 'Custom site',
  formTitle: 'Save or update site credentials',
  siteId: 'Site ID',
  label: 'Display label',
  loginUrl: 'Login URL',
  username: 'Username / email / phone',
  password: 'Password (leave blank to keep existing)',
  totpSecret: 'TOTP secret or otpauth:// URI (optional)',
  clearTotp: 'Clear stored TOTP secret',
  secondaryIdentifier: 'Secondary @handle or phone (X unusual-login check)',
  notes: 'Notes (non-secret)',
  saveSite: 'Save credentials',
  sendFeishuCard: 'Send Feishu Blind Card',
  cookieImportTitle: 'Import Playwright storageState / Cookies JSON',
  cookieImportHint: 'Paste a Playwright storageState JSON ({ cookies, origins }) or a JSON array of cookies.',
  importCookies: 'Import cookies JSON',
  savedSitesTitle: 'Saved sites',
  noSites: 'No sites stored in the browser vault yet. Pick a preset above or send a Feishu blind card.',
  activeSession: 'Active browser',
  pillPassword: 'Password',
  pillTotp: 'TOTP',
  pillCookies: 'Cookies',
  pillProfile: 'Profile',
  updatedViaWeb: 'Web UI',
  updatedViaLark: 'Feishu card',
  editMeta: 'Load metadata',
  closeSession: 'Close session',
  deleteSite: 'Delete',
  summaryCount: 'Configured sites',
  summaryActive: 'Open browser sessions',
  loading: 'Loading browser vault status…',
  feishuSent: 'Feishu blind credential card sent to owner DM.',
  feishuFailed: 'Feishu blind card not sent',
})

export const DICT_ZH: Readonly<Record<string, string>> = Object.freeze({
  navLabel: '浏览器凭据库',
  title: 'Ray 浏览器凭据库',
  subtitle: '双盲站点凭据托管与持久化 Playwright 拟人浏览器会话。',
  securityNotice: '密码、TOTP 密钥与 Cookie 仅写入宿主 ctx.credentials，绝不进入模型上下文、聊天记录或 ~/.ray 目录。',
  statusCard: '运行状态',
  credentialsHost: '宿主凭据服务',
  feishuChannel: '飞书盲填卡片',
  chromiumBinary: 'Chromium 浏览器',
  profilesRoot: '持久化 Profile 目录',
  ready: '可用',
  unavailable: '不可用',
  found: '已就绪',
  missing: '未找到',
  refresh: '刷新',
  presetsTitle: '快捷站点预设',
  presetX: 'X (x.com)',
  presetGithub: 'GitHub',
  presetCustom: '自定义站点',
  formTitle: '保存或更新站点凭据',
  siteId: '站点 ID',
  label: '显示名称',
  loginUrl: '登录页面 URL',
  username: '账号 / 邮箱 / 手机号',
  password: '密码（留空则保留现有密码）',
  totpSecret: 'TOTP 密钥或 otpauth:// URI（可选）',
  clearTotp: '清除已保存的 TOTP 密钥',
  secondaryIdentifier: '二次核验 @handle 或手机号（用于 X 异常登录检查）',
  notes: '备注（非敏感信息）',
  saveSite: '保存凭据',
  sendFeishuCard: '发送飞书私聊盲填卡片',
  cookieImportTitle: '导入 Playwright storageState / Cookie JSON',
  cookieImportHint: '粘贴 Playwright storageState JSON（{ cookies, origins }）或 Cookie 数组 JSON。',
  importCookies: '导入 Cookie JSON',
  savedSitesTitle: '已保存站点',
  noSites: '暂未保存站点凭据。可点击上方预设录入，或点击“发送飞书私聊盲填卡片”。',
  activeSession: '浏览器会话运行中',
  pillPassword: '密码',
  pillTotp: 'TOTP',
  pillCookies: 'Cookie',
  pillProfile: 'Profile',
  updatedViaWeb: 'Web 界面',
  updatedViaLark: '飞书卡片',
  editMeta: '载入元信息',
  closeSession: '关闭会话',
  deleteSite: '删除',
  summaryCount: '已配置站点',
  summaryActive: '活跃浏览器会话',
  loading: '正在加载浏览器凭据库状态…',
  feishuSent: '已向主人飞书私聊发送双盲凭据卡片。',
  feishuFailed: '未能发送飞书盲填卡片',
})

type Props = Record<string, unknown>

const el = (tag: string, props: Props, ...children: readonly unknown[]) => {
  const { key, ...rest } = props
  if (children.length === 0) return jsx(tag as never, rest as never, key as never)
  if (children.length === 1) return jsx(tag as never, { ...rest, children: children[0] } as never, key as never)
  return jsxs(tag as never, { ...rest, children } as never, key as never)
}

const ink = 'var(--dsw-alias-label-primary, #0f1115)'
const muted = 'var(--dsw-alias-label-secondary, #61666b)'
const caption = 'var(--dsw-alias-label-tertiary, #81858c)'
const hairline = 'var(--dsw-alias-border-l1, rgba(0, 0, 0, 0.06))'
const border = 'var(--dsw-alias-border-l2, rgba(0, 0, 0, 0.12))'
const borderStrong = 'var(--dsw-alias-border-l3, rgba(0, 0, 0, 0.18))'
const surface = 'var(--dsw-alias-settings-card-fill, var(--dsw-alias-bg-layer-2, transparent))'
const sunken = 'var(--dsw-alias-interactive-bg-hover, rgba(38, 49, 72, 0.06))'
const accent = 'var(--dsw-alias-state-business-primary, #4176e6)'
const success = 'var(--dsw-alias-state-success-primary, #22c55e)'
const warn = 'var(--dsw-alias-state-warn-primary, #f59e0b)'
const danger = 'var(--dsw-alias-state-error-primary, #ec1313)'
const monoFont = 'ui-monospace, SFMono-Regular, Menlo, monospace'

const tint = (color: string, percent: number) => `color-mix(in srgb, ${color} ${percent}%, transparent)`

const cardStyle = {
  border: `1px solid ${border}`,
  borderRadius: 12,
  padding: '16px 18px',
  background: surface,
  display: 'grid',
  gap: 12,
  minWidth: 0,
} as const

const inputStyle = {
  padding: '7px 10px',
  borderRadius: 8,
  border: `1px solid ${borderStrong}`,
  background: 'transparent',
  color: ink,
  fontSize: 13,
  lineHeight: 1.4,
  width: '100%',
  minWidth: 0,
  boxSizing: 'border-box',
} as const

const buttonStyle = {
  padding: '6px 12px',
  borderRadius: 8,
  border: `1px solid ${borderStrong}`,
  background: 'transparent',
  color: ink,
  fontSize: 13,
  fontWeight: 500,
  lineHeight: 1.4,
  cursor: 'pointer',
  whiteSpace: 'nowrap',
} as const

const primaryButtonStyle = {
  ...buttonStyle,
  border: '1px solid transparent',
  background: 'var(--dsw-alias-button-primary-fill, #0f1115)',
  color: 'var(--dsw-alias-label-primary-foreground, #ffffff)',
} as const

const accentButtonStyle = {
  ...buttonStyle,
  border: `1px solid ${tint(accent, 45)}`,
  background: tint(accent, 14),
  color: ink,
} as const

const dangerButtonStyle = {
  ...buttonStyle,
  color: danger,
  border: `1px solid ${tint(danger, 40)}`,
} as const

function detectActiveLang(locale: LocaleServiceLike | undefined): 'zh' | 'en' {
  const fromLocale = locale?.getSnapshot?.()?.active ?? locale?.getLocale?.()?.active
  if (typeof fromLocale === 'string' && fromLocale.trim() !== '') {
    return fromLocale.toLowerCase().startsWith('zh') ? 'zh' : 'en'
  }
  const navLang = typeof navigator !== 'undefined' ? navigator.language : 'en'
  return navLang.toLowerCase().startsWith('zh') ? 'zh' : 'en'
}

function useVaultTranslate(locale: LocaleServiceLike | undefined): (key: string) => string {
  const [, setTick] = useState(0)
  useEffect(() => {
    if (typeof locale?.subscribe !== 'function') return undefined
    return locale.subscribe(() => setTick(n => n + 1))
  }, [locale])

  const bound = typeof locale?.bind === 'function' ? locale.bind(LOCALE_NS) : undefined
  const lang = detectActiveLang(locale)
  const fallbackDict = lang === 'zh' ? DICT_ZH : DICT_EN

  return useCallback((key: string) => {
    if (bound !== undefined) {
      const translated = bound(key)
      if (translated && translated !== key && translated !== `${LOCALE_NS}.${key}`) {
        return translated
      }
    }
    return fallbackDict[key] ?? DICT_EN[key] ?? key
  }, [bound, fallbackDict])
}

function statusPill(label: string, tone: 'ok' | 'warn' | 'error' | 'neutral') {
  const color = tone === 'ok' ? success : tone === 'warn' ? warn : tone === 'error' ? danger : muted
  return el('span', {
    style: {
      display: 'inline-flex',
      alignItems: 'center',
      gap: 6,
      padding: '1px 9px 1px 7px',
      borderRadius: 999,
      fontSize: 12,
      fontWeight: 500,
      lineHeight: '20px',
      color: ink,
      background: tint(color, 14),
      border: `1px solid ${tint(color, 34)}`,
      whiteSpace: 'nowrap',
    },
  },
  el('span', { 'aria-hidden': true, style: { width: 6, height: 6, borderRadius: 999, background: color, flex: 'none' } }),
  label)
}

export function BrowserVaultIcon(props: Readonly<{ size?: number; active?: boolean }> = {}) {
  const size = props.size ?? 18
  return el('svg', {
    width: size,
    height: size,
    viewBox: '0 0 36 36',
    fill: 'none',
    'aria-hidden': true,
    style: { display: 'block', flex: 'none' },
  },
  el('path', {
    d: 'M18 4.5 29 8.8v7.7c0 7.1-4.6 12.6-11 15-6.4-2.4-11-7.9-11-15V8.8L18 4.5Z',
    stroke: 'currentColor',
    strokeWidth: 2.2,
    strokeLinejoin: 'round',
  }),
  el('path', {
    d: 'M12 13.5h12M18 17.2a2.6 2.6 0 0 0-1.3 4.85V24.5h2.6v-2.45a2.6 2.6 0 0 0-1.3-4.85Z',
    stroke: 'currentColor',
    strokeWidth: 2,
    strokeLinecap: 'round',
    strokeLinejoin: 'round',
  }))
}

export interface BrowserVaultPanelProps {
  readonly remote: BrowserVaultRemote
  readonly locale?: LocaleServiceLike
  readonly compact?: boolean
}

export function BrowserVaultPanel({ remote, locale, compact = false }: BrowserVaultPanelProps) {
  const t = useVaultTranslate(locale)
  const [status, setStatus] = useState<BrowserVaultStatus | null>(null)
  const [loading, setLoading] = useState(true)
  const [busy, setBusy] = useState(false)
  const [notice, setNotice] = useState<{ readonly tone: 'ok' | 'error'; readonly text: string } | null>(null)

  const [siteId, setSiteId] = useState('x')
  const [label, setLabel] = useState('X (x.com)')
  const [loginUrl, setLoginUrl] = useState('https://x.com/i/flow/login')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [totpSecret, setTotpSecret] = useState('')
  const [clearTotp, setClearTotp] = useState(false)
  const [secondaryIdentifier, setSecondaryIdentifier] = useState('')
  const [notes, setNotes] = useState('')
  const [storageStateJson, setStorageStateJson] = useState('')

  const refresh = useCallback(async () => {
    setLoading(true)
    try {
      const res = await remote.status()
      if (res.ok) {
        setStatus(res.value)
      } else {
        setNotice({ tone: 'error', text: res.error?.message ?? 'Failed to load status.' })
      }
    } catch (error) {
      setNotice({ tone: 'error', text: error instanceof Error ? error.message : String(error) })
    } finally {
      setLoading(false)
    }
  }, [remote])

  useEffect(() => {
    void refresh()
  }, [refresh])

  const applyPreset = (preset: 'x' | 'github' | 'custom') => {
    if (preset === 'x') {
      setSiteId('x')
      setLabel('X (x.com)')
      setLoginUrl('https://x.com/i/flow/login')
    } else if (preset === 'github') {
      setSiteId('github')
      setLabel('GitHub')
      setLoginUrl('https://github.com/login')
    } else {
      setSiteId('')
      setLabel('')
      setLoginUrl('https://')
    }
    setPassword('')
    setTotpSecret('')
    setClearTotp(false)
  }

  const handleSave = async () => {
    setBusy(true)
    setNotice(null)
    try {
      const res = await remote.upsertSite(
        siteId,
        label,
        loginUrl,
        username,
        password,
        totpSecret,
        clearTotp,
        secondaryIdentifier,
        notes,
      )
      if (!res.ok) {
        setNotice({ tone: 'error', text: res.error?.message ?? 'RPC error' })
      } else if (!res.value.ok) {
        setNotice({ tone: 'error', text: res.value.message })
      } else {
        setPassword('')
        setTotpSecret('')
        setClearTotp(false)
        setNotice({ tone: 'ok', text: res.value.message })
        await refresh()
      }
    } catch (error) {
      setNotice({ tone: 'error', text: error instanceof Error ? error.message : String(error) })
    } finally {
      setBusy(false)
    }
  }

  const handleImportCookies = async () => {
    setBusy(true)
    setNotice(null)
    try {
      const res = await remote.importStorageState(siteId, label, loginUrl, username, storageStateJson)
      if (!res.ok) {
        setNotice({ tone: 'error', text: res.error?.message ?? 'RPC error' })
      } else if (!res.value.ok) {
        setNotice({ tone: 'error', text: res.value.message })
      } else {
        setStorageStateJson('')
        setNotice({ tone: 'ok', text: res.value.message })
        await refresh()
      }
    } catch (error) {
      setNotice({ tone: 'error', text: error instanceof Error ? error.message : String(error) })
    } finally {
      setBusy(false)
    }
  }

  const handleSendFeishuCard = async () => {
    setBusy(true)
    setNotice(null)
    try {
      const res = await remote.sendFeishuBlindCard(siteId, label, loginUrl, username, secondaryIdentifier)
      if (!res.ok) {
        setNotice({ tone: 'error', text: res.error?.message ?? t('feishuFailed') })
      } else if (res.value.sent) {
        setNotice({ tone: 'ok', text: t('feishuSent') })
      } else {
        setNotice({ tone: 'error', text: `${t('feishuFailed')}: ${res.value.reason ?? ''}` })
      }
    } catch (error) {
      setNotice({ tone: 'error', text: error instanceof Error ? error.message : String(error) })
    } finally {
      setBusy(false)
    }
  }

  const handleCloseSession = async (targetSiteId: string) => {
    setBusy(true)
    setNotice(null)
    try {
      const res = await remote.closeSession(targetSiteId)
      if (res.ok && res.value.ok) {
        setNotice({ tone: 'ok', text: res.value.message })
        await refresh()
      } else {
        setNotice({ tone: 'error', text: res.ok ? res.value.message : (res.error?.message ?? 'Failed to close session') })
      }
    } finally {
      setBusy(false)
    }
  }

  const handleDeleteSite = async (targetSiteId: string) => {
    setBusy(true)
    setNotice(null)
    try {
      const res = await remote.deleteSite(targetSiteId)
      if (res.ok && res.value.ok) {
        setNotice({ tone: 'ok', text: res.value.message })
        await refresh()
      } else {
        setNotice({ tone: 'error', text: res.ok ? res.value.message : (res.error?.message ?? 'Failed to delete site') })
      }
    } finally {
      setBusy(false)
    }
  }

  if (compact) {
    return el('div', { style: { ...cardStyle, padding: '12px 14px' } },
      el('div', { style: { display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 12 } },
        el('div', { style: { display: 'grid', gap: 2 } },
          el('strong', { style: { fontSize: 13, color: ink } }, t('title')),
          el('span', { style: { fontSize: 12, color: muted } }, t('subtitle'))),
        statusPill(
          status === null ? t('loading') : `${t('summaryCount')}: ${status.sites.length}`,
          status !== null && status.credentialsAvailable ? 'ok' : 'neutral',
        )),
      status === null
        ? null
        : el('div', { style: { display: 'flex', gap: 8, flexWrap: 'wrap', fontSize: 12, color: muted } },
            statusPill(`${t('summaryActive')}: ${status.activeSessions.length}`, status.activeSessions.length > 0 ? 'ok' : 'neutral'),
            statusPill(`${t('chromiumBinary')}: ${status.executableFound ? t('found') : t('missing')}`, status.executableFound ? 'ok' : 'warn')))
  }

  const activeSet = new Set((status?.activeSessions ?? []).map(s => s.siteId))

  const labeledInput = (
    fieldLabel: string,
    value: string,
    onChange: (next: string) => void,
    options: { readonly type?: string; readonly placeholder?: string } = {},
  ) => el('label', { style: { display: 'grid', gap: 4, fontSize: 12, fontWeight: 500, color: muted, minWidth: 0, flex: '1 1 220px' } },
    el('span', {}, fieldLabel),
    el('input', {
      type: options.type ?? 'text',
      value,
      placeholder: options.placeholder ?? '',
      autoComplete: options.type === 'password' ? 'new-password' : 'off',
      style: inputStyle,
      onChange: (event: { target: { value: string } }) => onChange(event.target.value),
    }))

  return el('div', {
    style: {
      padding: '24px 20px 36px',
      maxWidth: 880,
      margin: '0 auto',
      display: 'grid',
      gap: 16,
      color: ink,
      fontSize: 13,
      lineHeight: 1.5,
      boxSizing: 'border-box',
    },
  },
  // Header
  el('div', { style: { display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', gap: 12, flexWrap: 'wrap' } },
    el('div', { style: { display: 'grid', gap: 4 } },
      el('div', { style: { display: 'flex', alignItems: 'center', gap: 8 } },
        jsx(BrowserVaultIcon, { size: 22 }),
        el('h2', { style: { margin: 0, fontSize: 18, fontWeight: 600, color: ink } }, t('title'))),
      el('p', { style: { margin: 0, fontSize: 13, color: muted } }, t('subtitle'))),
    el('div', { style: { display: 'flex', gap: 8, flexWrap: 'wrap' } },
      el('button', {
        type: 'button',
        disabled: busy,
        style: accentButtonStyle,
        onClick: () => { void handleSendFeishuCard() },
      }, t('sendFeishuCard')),
      el('button', {
        type: 'button',
        disabled: loading || busy,
        style: buttonStyle,
        onClick: () => { void refresh() },
      }, t('refresh')))),

  // Security banner
  el('div', {
    style: {
      padding: '10px 14px',
      borderRadius: 10,
      border: `1px solid ${tint(accent, 35)}`,
      background: tint(accent, 10),
      fontSize: 12,
      color: ink,
    },
  }, t('securityNotice')),

  // Notice banner
  notice === null
    ? null
    : el('div', {
        role: 'status',
        style: {
          padding: '10px 14px',
          borderRadius: 10,
          border: `1px solid ${tint(notice.tone === 'ok' ? success : danger, 40)}`,
          background: tint(notice.tone === 'ok' ? success : danger, 12),
          fontSize: 12,
          color: ink,
        },
      }, notice.text),

  // Runtime status card
  el('div', { style: cardStyle },
    el('h3', { style: { margin: 0, fontSize: 14, fontWeight: 600 } }, t('statusCard')),
    loading && status === null
      ? el('p', { style: { margin: 0, color: caption } }, t('loading'))
      : status === null
        ? null
        : el('div', { style: { display: 'grid', gap: 8 } },
            el('div', { style: { display: 'flex', gap: 8, flexWrap: 'wrap' } },
              statusPill(`${t('credentialsHost')}: ${status.credentialsAvailable ? t('ready') : t('unavailable')}`, status.credentialsAvailable ? 'ok' : 'error'),
              statusPill(`${t('feishuChannel')}: ${status.larkChannelAvailable ? t('ready') : t('unavailable')}`, status.larkChannelAvailable ? 'ok' : 'neutral'),
              statusPill(`${t('chromiumBinary')}: ${status.executableFound ? t('found') : t('missing')}`, status.executableFound ? 'ok' : 'warn')),
            el('div', { style: { fontSize: 12, color: caption, fontFamily: monoFont, overflowWrap: 'anywhere' } },
              `${t('profilesRoot')}: ${status.profilesDir}`))),

  // Quick presets + Credential form
  el('div', { style: cardStyle },
    el('div', { style: { display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, flexWrap: 'wrap' } },
      el('h3', { style: { margin: 0, fontSize: 14, fontWeight: 600 } }, t('formTitle')),
      el('div', { style: { display: 'flex', gap: 6, flexWrap: 'wrap' } },
        el('button', { type: 'button', style: buttonStyle, onClick: () => applyPreset('x') }, t('presetX')),
        el('button', { type: 'button', style: buttonStyle, onClick: () => applyPreset('github') }, t('presetGithub')),
        el('button', { type: 'button', style: buttonStyle, onClick: () => applyPreset('custom') }, t('presetCustom')))),
    el('div', { style: { display: 'flex', gap: 10, flexWrap: 'wrap' } },
      labeledInput(t('siteId'), siteId, setSiteId, { placeholder: 'x' }),
      labeledInput(t('label'), label, setLabel, { placeholder: 'X (x.com)' })),
    labeledInput(t('loginUrl'), loginUrl, setLoginUrl, { placeholder: 'https://x.com/i/flow/login' }),
    el('div', { style: { display: 'flex', gap: 10, flexWrap: 'wrap' } },
      labeledInput(t('username'), username, setUsername, { placeholder: 'email / phone / @handle' }),
      labeledInput(t('secondaryIdentifier'), secondaryIdentifier, setSecondaryIdentifier, { placeholder: '@handle' })),
    el('div', { style: { display: 'flex', gap: 10, flexWrap: 'wrap' } },
      labeledInput(t('password'), password, setPassword, { type: 'password', placeholder: '••••••••' }),
      labeledInput(t('totpSecret'), totpSecret, setTotpSecret, { type: 'password', placeholder: 'BASE32 or otpauth://totp/...' })),
    el('label', { style: { display: 'inline-flex', alignItems: 'center', gap: 8, fontSize: 12, color: muted, cursor: 'pointer' } },
      el('input', {
        type: 'checkbox',
        checked: clearTotp,
        onChange: (event: { target: { checked: boolean } }) => setClearTotp(event.target.checked),
      }),
      el('span', {}, t('clearTotp'))),
    labeledInput(t('notes'), notes, setNotes, { placeholder: '' }),
    el('div', { style: { display: 'flex', gap: 8, flexWrap: 'wrap' } },
      el('button', {
        type: 'button',
        disabled: busy,
        style: primaryButtonStyle,
        onClick: () => { void handleSave() },
      }, t('saveSite')),
      el('button', {
        type: 'button',
        disabled: busy,
        style: accentButtonStyle,
        onClick: () => { void handleSendFeishuCard() },
      }, t('sendFeishuCard')))),

  // Cookie / storageState JSON import card
  el('div', { style: cardStyle },
    el('h3', { style: { margin: 0, fontSize: 14, fontWeight: 600 } }, t('cookieImportTitle')),
    el('p', { style: { margin: 0, fontSize: 12, color: caption } }, t('cookieImportHint')),
    el('textarea', {
      value: storageStateJson,
      rows: 4,
      placeholder: '{"cookies":[{"name":"auth_token","value":"...","domain":".x.com","path":"/"}]}',
      style: { ...inputStyle, fontFamily: monoFont, resize: 'vertical' },
      onChange: (event: { target: { value: string } }) => setStorageStateJson(event.target.value),
    }),
    el('div', { style: { display: 'flex', gap: 8 } },
      el('button', {
        type: 'button',
        disabled: busy || storageStateJson.trim() === '',
        style: buttonStyle,
        onClick: () => { void handleImportCookies() },
      }, t('importCookies')))),

  // Saved sites list
  el('div', { style: cardStyle },
    el('h3', { style: { margin: 0, fontSize: 14, fontWeight: 600 } }, t('savedSitesTitle')),
    (status?.sites.length ?? 0) === 0
      ? el('div', {
          style: {
            padding: '14px 12px',
            borderRadius: 10,
            border: `1px dashed ${border}`,
            color: caption,
            fontSize: 12,
            textAlign: 'center',
          },
        }, t('noSites'))
      : el('div', { style: { display: 'grid', background: sunken, borderRadius: 10, padding: '4px 12px' } },
          ...(status?.sites ?? []).map((site, idx) =>
            el('div', {
              key: site.siteId,
              style: {
                display: 'grid',
                gap: 8,
                padding: '10px 0',
                borderTop: idx === 0 ? 'none' : `1px solid ${hairline}`,
              },
            },
            el('div', { style: { display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 10, flexWrap: 'wrap' } },
              el('div', { style: { display: 'grid', gap: 2 } },
                el('div', { style: { display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' } },
                  el('strong', { style: { fontSize: 13, color: ink } }, `${site.label} (${site.siteId})`),
                  el('span', { style: { fontSize: 12, fontFamily: monoFont, color: muted } }, site.maskedUsername),
                  site.secondaryIdentifier ? el('span', { style: { fontSize: 11, color: caption } }, site.secondaryIdentifier) : null),
                el('span', { style: { fontSize: 11, color: caption, fontFamily: monoFont } },
                  `${site.loginUrl} · ${site.updatedVia === 'lark-card' ? t('updatedViaLark') : t('updatedViaWeb')}`)),
              el('div', { style: { display: 'flex', gap: 6, flexWrap: 'wrap', alignItems: 'center' } },
                statusPill(t('pillPassword'), site.hasPassword ? 'ok' : 'neutral'),
                statusPill(t('pillTotp'), site.hasTotp ? 'ok' : 'neutral'),
                statusPill(t('pillCookies'), site.hasStorageState ? 'ok' : 'neutral'),
                statusPill(t('pillProfile'), site.hasPersistentProfile ? 'ok' : 'neutral'),
                activeSet.has(site.siteId) ? statusPill(t('activeSession'), 'ok') : null)),
            el('div', { style: { display: 'flex', gap: 8, flexWrap: 'wrap' } },
              el('button', {
                type: 'button',
                style: buttonStyle,
                onClick: () => {
                  setSiteId(site.siteId)
                  setLabel(site.label)
                  setLoginUrl(site.loginUrl)
                  setSecondaryIdentifier(site.secondaryIdentifier ?? '')
                  setNotes(site.notes ?? '')
                  setPassword('')
                  setTotpSecret('')
                  setClearTotp(false)
                },
              }, t('editMeta')),
              activeSet.has(site.siteId)
                ? el('button', {
                    type: 'button',
                    disabled: busy,
                    style: buttonStyle,
                    onClick: () => { void handleCloseSession(site.siteId) },
                  }, t('closeSession'))
                : null,
              el('button', {
                type: 'button',
                disabled: busy,
                style: dangerButtonStyle,
                onClick: () => { void handleDeleteSite(site.siteId) },
              }, t('deleteSite'))))))))
}

export async function apply(ctx: ClientContext): Promise<() => Promise<void>> {
  const unmount = await ctx.remote.$mount(TYPERT_REMOTE)
  const locale = ctx.get?.<LocaleServiceLike>('locale')
  const localeDisposers: Array<() => void> = []
  if (typeof locale?.register === 'function') {
    try {
      localeDisposers.push(locale.register(LOCALE_NS, 'en', { ...DICT_EN }))
      localeDisposers.push(locale.register(LOCALE_NS, 'zh', { ...DICT_ZH }))
    } catch {
      // Ignore duplicate locale registration across HMR generations.
    }
  }

  const labelFn = () => {
    const lang = detectActiveLang(locale)
    return lang === 'zh' ? DICT_ZH['navLabel']! : DICT_EN['navLabel']!
  }

  try {
    const injection = ctx.inject(['remote.browserVault', 'slots'], (runtime) => {
      const remote = runtime.remote.browserVault
      const fullPanel = () => el(
        'div',
        { style: { height: '100%', overflowY: 'auto', boxSizing: 'border-box' } },
        jsx(BrowserVaultPanel, { remote, locale }),
      )
      const bundleConfig = (props: Readonly<{ view?: 'summary' | 'page' }> = {}) =>
        jsx(BrowserVaultPanel, { remote, locale, compact: props.view === 'summary' })

      const disposers = [
        runtime.slots.inject('sidebar.panellist', () => runtime.slots.register(
          { name: 'sidebar.panellist', id: 'ray-browser-vault', order: 35, label: labelFn },
          BrowserVaultIcon,
        )),
        runtime.slots.inject('main', () => runtime.slots.register(
          { name: 'main', key: 'ray-browser-vault' },
          fullPanel,
        )),
        runtime.slots.inject('settings.section', () => runtime.slots.register(
          { name: 'settings.section', id: 'ray-browser-vault', order: 24, label: labelFn },
          fullPanel,
        )),
        runtime.slots.inject('settings.section.icon', () => runtime.slots.register(
          { name: 'settings.section.icon', id: 'ray-browser-vault' },
          BrowserVaultIcon,
        )),
        runtime.slots.inject('plugins.bundle.config', () => runtime.slots.register(
          { name: 'plugins.bundle.config', key: '@dsh-ray/ray-browser-vault' },
          bundleConfig,
        )),
      ]

      return () => {
        for (const dispose of [...disposers].reverse()) {
          try { dispose() } catch { /* ignore */ }
        }
      }
    })

    return async () => {
      await injection.dispose()
      for (const dispose of localeDisposers) {
        try { dispose() } catch { /* ignore */ }
      }
      await unmount()
    }
  } catch (error) {
    for (const dispose of localeDisposers) {
      try { dispose() } catch { /* ignore */ }
    }
    await unmount()
    throw error
  }
}
