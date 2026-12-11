import { existsSync, mkdirSync, readdirSync } from 'node:fs'
import { homedir } from 'node:os'
import { delimiter, join, resolve } from 'node:path'
import { chromium, type BrowserContext, type Locator, type Page } from 'playwright-core'
import {
  assertOutsideRayHome,
  normalizeSiteId,
  parseStorageStateJson,
  redactSecretsFromText,
} from './vault.js'

export interface BrowserEngineConfig {
  readonly headless: boolean
  readonly executablePath: string
  readonly profilesDir: string
  readonly screenshotsDir: string
  readonly defaultTimeoutMs: number
  readonly fastMode: boolean
}

export interface ActiveSessionInfo {
  readonly siteId: string
  readonly url: string
  readonly title: string
  readonly openSince: number
  readonly dismissedDialogs: number
  readonly pendingHandoff?: string
}

export interface DismissObstructionsResult {
  readonly dismissedCount: number
  readonly skippedAuthDialogs: number
  readonly actions: readonly string[]
}

export interface PageSnapshot {
  readonly siteId: string
  readonly url: string
  readonly title: string
  readonly textExcerpt: string
  readonly interactiveHints: readonly string[]
  readonly dismissedDialogs: number
  readonly screenshotPath?: string
}

interface ManagedSiteSession {
  readonly siteId: string
  readonly context: BrowserContext
  page: Page
  readonly openSince: number
  dismissedDialogs: number
  pendingHandoff?: string | undefined
  injectedCookiesDigest?: string
}

const DEFAULT_SCREENSHOTS_DIR = '/tmp/ray-browser-vault-shots'

export function resolveDefaultProfilesDir(env: NodeJS.ProcessEnv = process.env): string {
  const dshHome = env['DSH_HOME']?.trim()
  const base = dshHome !== undefined && dshHome !== '' ? dshHome : join(homedir(), '.dsh')
  return resolve(base, 'assistant-workspace', '.browser-profiles')
}

export function resolvePlaywrightBrowsersPath(env: NodeJS.ProcessEnv = process.env): string {
  const configured = env['PLAYWRIGHT_BROWSERS_PATH']?.trim()
  if (configured !== undefined && configured !== '' && configured !== '0') {
    return resolve(configured)
  }
  return resolve(homedir(), '.cache', 'ms-playwright')
}

function candidateExecutablePathsForRevision(revisionDir: string, platform: NodeJS.Platform): string[] {
  if (platform === 'darwin') {
    return [
      join(revisionDir, 'chrome-mac-arm64', 'Google Chrome for Testing.app', 'Contents', 'MacOS', 'Google Chrome for Testing'),
      join(revisionDir, 'chrome-mac', 'Chromium.app', 'Contents', 'MacOS', 'Chromium'),
      join(revisionDir, 'chrome-mac-x64', 'Google Chrome for Testing.app', 'Contents', 'MacOS', 'Google Chrome for Testing'),
    ]
  }
  if (platform === 'win32') {
    return [
      join(revisionDir, 'chrome-win64', 'chrome.exe'),
      join(revisionDir, 'chrome-win', 'chrome.exe'),
    ]
  }
  return [
    join(revisionDir, 'chrome-linux64', 'chrome'),
    join(revisionDir, 'chrome-linux', 'chrome'),
  ]
}

function findInSystemPath(binaryNames: readonly string[], env: NodeJS.ProcessEnv): string | undefined {
  const pathEnv = env['PATH'] ?? ''
  const dirs = pathEnv.split(delimiter).filter(Boolean)
  for (const name of binaryNames) {
    for (const dir of dirs) {
      const candidate = join(dir, name)
      if (existsSync(candidate)) return candidate
    }
  }
  return undefined
}

/**
 * Resolve Chromium executable in strict priority order:
 * 1. Explicit `explicitPath` if non-empty and exists on disk;
 * 2. Playwright's `chromium.executablePath()` if it exists on disk;
 * 3. Highest-revision `chromium-*` under `PLAYWRIGHT_BROWSERS_PATH ?? ~/.cache/ms-playwright`;
 * 4. System `google-chrome-stable` / `google-chrome` / `chromium` / `chromium-browser`.
 */
export function discoverChromiumExecutable(
  explicitPath = '',
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): string | undefined {
  const trimmedExplicit = explicitPath.trim()
  if (trimmedExplicit !== '' && existsSync(trimmedExplicit)) {
    return resolve(trimmedExplicit)
  }

  try {
    const defaultPwPath = chromium.executablePath()
    if (defaultPwPath && existsSync(defaultPwPath)) {
      return defaultPwPath
    }
  } catch {
    // Ignore Playwright resolution failure when bundled browser revision is absent.
  }

  const browsersRoot = resolvePlaywrightBrowsersPath(env)
  if (existsSync(browsersRoot)) {
    try {
      const revisions = readdirSync(browsersRoot, { withFileTypes: true })
        .filter(entry => entry.isDirectory() && /^chromium-\d+$/u.test(entry.name))
        .map(entry => ({
          name: entry.name,
          rev: Number.parseInt(entry.name.slice('chromium-'.length), 10),
        }))
        .sort((a, b) => b.rev - a.rev)

      for (const entry of revisions) {
        const revDir = join(browsersRoot, entry.name)
        for (const candidate of candidateExecutablePathsForRevision(revDir, platform)) {
          if (existsSync(candidate)) return candidate
        }
      }
    } catch {
      // Fall through to system browser discovery.
    }
  }

  const systemCandidates = platform === 'darwin'
    ? [
        '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
        '/Applications/Chromium.app/Contents/MacOS/Chromium',
      ]
    : platform === 'win32'
      ? [
          'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
          'C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe',
        ]
      : [
          '/usr/bin/google-chrome-stable',
          '/usr/bin/google-chrome',
          '/usr/bin/chromium',
          '/usr/bin/chromium-browser',
          '/snap/bin/chromium',
        ]

  for (const candidate of systemCandidates) {
    if (existsSync(candidate)) return candidate
  }

  const pathNames = platform === 'win32'
    ? ['chrome.exe', 'chromium.exe']
    : ['google-chrome-stable', 'google-chrome', 'chromium', 'chromium-browser']
  return findInSystemPath(pathNames, env)
}

function randomBetween(min: number, max: number): number {
  if (max <= min) return min
  return min + Math.floor(Math.random() * (max - min + 1))
}

export async function humanPause(minMs: number, maxMs: number, fastMode = false): Promise<void> {
  const scale = fastMode ? 0.1 : 1
  const low = Math.max(5, Math.round(minMs * scale))
  const high = Math.max(low, Math.round(maxMs * scale))
  const ms = randomBetween(low, high)
  await new Promise(resolveTimer => setTimeout(resolveTimer, ms))
}

export async function humanClick(
  locator: Locator,
  options: { readonly fastMode?: boolean; readonly timeoutMs?: number } = {},
): Promise<void> {
  const timeout = options.timeoutMs ?? 8_000
  await locator.waitFor({ state: 'visible', timeout })
  await locator.scrollIntoViewIfNeeded({ timeout }).catch(() => {})
  const box = await locator.boundingBox()
  if (box !== null && box.width > 2 && box.height > 2) {
    const page = locator.page()
    const targetX = box.x + box.width * (0.35 + Math.random() * 0.3)
    const targetY = box.y + box.height * (0.35 + Math.random() * 0.3)
    await page.mouse.move(targetX, targetY, { steps: options.fastMode ? 2 : randomBetween(4, 9) }).catch(() => {})
    await humanPause(40, 120, options.fastMode)
  }
  await locator.click({ timeout })
  await humanPause(80, 180, options.fastMode)
}

export async function humanType(
  locator: Locator,
  text: string,
  options: {
    readonly secret?: boolean
    readonly clearFirst?: boolean
    readonly fastMode?: boolean
    readonly timeoutMs?: number
  } = {},
): Promise<void> {
  const timeout = options.timeoutMs ?? 8_000
  try {
    await locator.waitFor({ state: 'visible', timeout })
    await locator.scrollIntoViewIfNeeded({ timeout }).catch(() => {})
    await humanClick(locator, { fastMode: options.fastMode ?? false, timeoutMs: timeout })
    if (options.clearFirst !== false) {
      await locator.fill('', { timeout }).catch(() => {})
    }
    const perCharDelay = options.fastMode ? 4 : randomBetween(28, 65)
    await locator.pressSequentially(text, { delay: perCharDelay, timeout })
    await humanPause(70, 160, options.fastMode)
  } catch (error) {
    if (options.secret) {
      throw new Error('Failed to enter protected credential value into the target input field.')
    }
    throw error
  }
}

export async function humanScroll(
  page: Page,
  deltaY: number,
  options: { readonly fastMode?: boolean } = {},
): Promise<void> {
  const clamped = Math.max(-4_000, Math.min(4_000, deltaY))
  const steps = options.fastMode ? 2 : Math.max(3, Math.min(10, Math.ceil(Math.abs(clamped) / 140)))
  const stepDelta = clamped / steps
  for (let i = 0; i < steps; i += 1) {
    await page.mouse.wheel(0, stepDelta)
    await humanPause(25, 65, options.fastMode)
  }
}

/**
 * Safely dismiss cookie consent banners and non-auth promotional/modal overlays.
 *
 * CRITICAL X.COM GUARD:
 * - Never clicks `[data-testid="app-bar-close"]` on `/login` or `/i/flow/` routes.
 * - Never clicks any close button inside a `[role="dialog"]`, `[aria-modal="true"]`,
 *   or modal container that contains authentication inputs (`input[type="password"]`,
 *   `input[autocomplete="username"]`, `input[data-testid="ocfEnterTextTextInput"]`,
 *   `input[autocomplete="one-time-code"]`, `input[name="password"]`, or login submit button).
 */
export async function dismissObstructions(
  page: Page,
  options: { readonly fastMode?: boolean } = {},
): Promise<DismissObstructionsResult> {
  const actions: string[] = []
  let dismissedCount = 0
  let skippedAuthDialogs = 0

  const result = await page.evaluate(() => {
    const authInputSelector = [
      'input[type="password"]',
      'input[autocomplete="username"]',
      'input[data-testid="ocfEnterTextTextInput"]',
      'input[autocomplete="one-time-code"]',
      'input[name="password"]',
      'input[name="verfication_code"]',
      'input[name="verification_code"]',
      '[data-testid="LoginForm_Login_Button"]',
    ].join(', ')

    const pathname = window.location.pathname.toLowerCase()
    const isAuthRoute = pathname.includes('/login')
      || pathname.includes('/i/flow/')
      || pathname.includes('/signin')
      || pathname.includes('/sign-in')
      || pathname.includes('/oauth')
      || pathname.includes('/session')

    const isVisible = (el: Element | null): el is HTMLElement => {
      if (!(el instanceof HTMLElement)) return false
      const style = window.getComputedStyle(el)
      if (style.display === 'none' || style.visibility === 'hidden' || Number.parseFloat(style.opacity || '1') === 0) {
        return false
      }
      const rect = el.getBoundingClientRect()
      return rect.width > 4 && rect.height > 4
    }

    const isProtectedAuthContainer = (el: Element | null): boolean => {
      if (el === null) return false
      if (el.querySelector(authInputSelector) !== null) return true
      if (isAuthRoute && el.querySelector('input[name="text"]') !== null) return true
      return false
    }

    const clicked: string[] = []
    let skippedAuth = 0

    // 1. Cookie consent banners (explicit well-known selectors + safe text matching)
    const cookieSelectors = [
      '#onetrust-accept-btn-handler',
      '[data-testid="BottomBar"] button',
      'button[id*="accept-cookie" i]',
      'button[data-testid*="cookie-accept" i]',
      'button[data-testid*="accept-cookies" i]',
    ]
    const acceptCookiePattern = /^(accept( all)?( cookies)?|allow all( cookies)?|agree( and continue)?|got it|同意并继续|同意|接受全部( Cookie)?|全部接受|接受)$/iu
    const cookieContextPattern = /(cookie|consent|privacy|隐私|饼干|使用 cookie)/iu

    for (const sel of cookieSelectors) {
      const nodes = Array.from(document.querySelectorAll(sel))
      for (const node of nodes) {
        if (!isVisible(node)) continue
        if (isAuthRoute && node.matches('[data-testid="app-bar-close"]')) {
          skippedAuth += 1
          continue
        }
        const enclosingDialog = node.closest('[role="dialog"], [aria-modal="true"], form')
        if (enclosingDialog !== null && isProtectedAuthContainer(enclosingDialog)) {
          skippedAuth += 1
          continue
        }
        const text = (node.innerText || node.getAttribute('aria-label') || '').trim()
        if (sel === '[data-testid="BottomBar"] button' && !acceptCookiePattern.test(text) && !/accept|同意|接受/iu.test(text)) {
          continue
        }
        node.click()
        clicked.push(`cookie:${sel}`)
      }
    }

    // Generic visible cookie banner button scan (only when banner mentions cookies/privacy)
    const allButtons = Array.from(document.querySelectorAll('button, [role="button"]'))
    for (const btn of allButtons) {
      if (!isVisible(btn)) continue
      const label = (btn.innerText || btn.getAttribute('aria-label') || '').trim()
      if (!acceptCookiePattern.test(label)) continue
      const banner = btn.closest('[id*="cookie" i], [class*="cookie" i], [data-testid*="cookie" i], [role="region"], [role="banner"], aside, footer, div')
      if (banner === null) continue
      if (isProtectedAuthContainer(banner.closest('[role="dialog"], [aria-modal="true"]'))) {
        skippedAuth += 1
        continue
      }
      const contextText = (banner.textContent || '').slice(0, 600)
      if (!cookieContextPattern.test(contextText)) continue
      btn.click()
      clicked.push(`cookie-text:${label.slice(0, 32)}`)
      break
    }

    // 2. Non-auth promotional / modal overlays
    const modals = Array.from(document.querySelectorAll('[role="dialog"], [aria-modal="true"], [data-modal="promo"], .promo-modal'))
    for (const modal of modals) {
      if (!isVisible(modal)) continue
      // CRITICAL X.COM GUARD: NEVER dismiss any dialog containing auth inputs!
      if (isProtectedAuthContainer(modal)) {
        skippedAuth += 1
        continue
      }
      const closeBtn = modal.querySelector(
        'button[aria-label="Close" i], button[aria-label="Dismiss" i], button[aria-label="关闭"], [data-testid*="close" i], [data-dismiss="modal"], button.modal-close',
      )
      if (!isVisible(closeBtn)) continue
      // Double-check app-bar-close guard on auth routes
      if (isAuthRoute && closeBtn.matches('[data-testid="app-bar-close"]')) {
        skippedAuth += 1
        continue
      }
      closeBtn.click()
      clicked.push('modal-close')
    }

    return { clicked, skippedAuth }
  }).catch(() => ({ clicked: [] as string[], skippedAuth: 0 }))

  dismissedCount += result.clicked.length
  skippedAuthDialogs += result.skippedAuth
  actions.push(...result.clicked)
  if (dismissedCount > 0) {
    await humanPause(120, 260, options.fastMode)
  }
  return {
    dismissedCount,
    skippedAuthDialogs,
    actions,
  }
}

/**
 * Capture a sanitized page snapshot safe for LLM consumption.
 * Explicitly excludes password/OTP input values and redacts any known secret tokens.
 */
export async function captureSnapshot(
  page: Page,
  siteId: string,
  options: {
    readonly dismissedDialogs?: number
    readonly screenshotsDir?: string
    readonly takeScreenshot?: boolean
    readonly redactSecrets?: readonly (string | undefined)[]
    readonly maxTextChars?: number
  } = {},
): Promise<PageSnapshot> {
  const maxTextChars = Math.max(200, Math.min(8_000, options.maxTextChars ?? 3_000))
  const secrets = options.redactSecrets ?? []
  const url = redactSecretsFromText(page.url(), secrets)
  const rawTitle = await page.title().catch(() => '')
  const title = redactSecretsFromText(rawTitle, secrets)

  const domInfo = await page.evaluate((limit: number) => {
    const isVisible = (el: Element): el is HTMLElement => {
      if (!(el instanceof HTMLElement)) return false
      const style = window.getComputedStyle(el)
      if (style.display === 'none' || style.visibility === 'hidden') return false
      const rect = el.getBoundingClientRect()
      return rect.width > 0 && rect.height > 0
    }
    const text = (document.body?.innerText ?? '').replace(/\s+\n/g, '\n').trim().slice(0, limit)
    const hints: string[] = []
    const interactive = Array.from(document.querySelectorAll('a, button, input, textarea, [role="button"], [role="link"]'))
    for (const el of interactive) {
      if (hints.length >= 25) break
      if (!isVisible(el)) continue
      const tag = el.tagName.toLowerCase()
      const testId = el.getAttribute('data-testid')
      const aria = el.getAttribute('aria-label')
      const name = el.getAttribute('name')
      const type = el.getAttribute('type')
      const label = tag === 'input'
        ? `${tag}[type=${type || 'text'}${name ? `,name=${name}` : ''}${testId ? `,testid=${testId}` : ''}]`
        : `${tag}${testId ? `[testid=${testId}]` : ''}: ${(aria || el.innerText || '').trim().slice(0, 48)}`
      if (label.trim() !== '') hints.push(label)
    }
    return { text, hints }
  }, maxTextChars).catch(() => ({ text: '', hints: [] as string[] }))

  let screenshotPath: string | undefined
  if (options.takeScreenshot === true) {
    const shotsDir = assertOutsideRayHome(
      options.screenshotsDir !== undefined && options.screenshotsDir.trim() !== ''
        ? options.screenshotsDir
        : DEFAULT_SCREENSHOTS_DIR,
      'screenshotsDir',
    )
    mkdirSync(shotsDir, { recursive: true })
    const filename = `${normalizeSiteId(siteId)}-${Date.now()}.png`
    const fullPath = assertOutsideRayHome(join(shotsDir, filename), 'screenshotPath')
    await page.screenshot({ path: fullPath, fullPage: false })
    screenshotPath = fullPath
  }

  return {
    siteId,
    url,
    title,
    textExcerpt: redactSecretsFromText(domInfo.text, secrets),
    interactiveHints: domInfo.hints.map(hint => redactSecretsFromText(hint, secrets)),
    dismissedDialogs: options.dismissedDialogs ?? 0,
    ...(screenshotPath !== undefined ? { screenshotPath } : {}),
  }
}

export class BrowserEngine {
  private readonly sessions = new Map<string, ManagedSiteSession>()
  private config: BrowserEngineConfig

  constructor(config: Partial<BrowserEngineConfig> = {}) {
    this.config = this.normalizeConfig(config)
  }

  private normalizeConfig(input: Partial<BrowserEngineConfig>): BrowserEngineConfig {
    const rawProfilesDir = input.profilesDir !== undefined && input.profilesDir.trim() !== ''
      ? input.profilesDir.trim()
      : resolveDefaultProfilesDir()
    const rawScreenshotsDir = input.screenshotsDir !== undefined && input.screenshotsDir.trim() !== ''
      ? input.screenshotsDir.trim()
      : DEFAULT_SCREENSHOTS_DIR
    return {
      headless: input.headless ?? true,
      executablePath: input.executablePath?.trim() ?? '',
      profilesDir: assertOutsideRayHome(rawProfilesDir, 'profilesDir'),
      screenshotsDir: assertOutsideRayHome(rawScreenshotsDir, 'screenshotsDir'),
      defaultTimeoutMs: Math.max(2_000, Math.min(120_000, input.defaultTimeoutMs ?? 20_000)),
      fastMode: input.fastMode ?? false,
    }
  }

  getConfig(): BrowserEngineConfig {
    return this.config
  }

  updateConfig(input: Partial<BrowserEngineConfig>): void {
    this.config = this.normalizeConfig({ ...this.config, ...input })
  }

  resolveExecutablePath(): string | undefined {
    return discoverChromiumExecutable(this.config.executablePath)
  }

  getSiteProfileDir(rawSiteId: string): string {
    const siteId = normalizeSiteId(rawSiteId)
    const profilesRoot = assertOutsideRayHome(this.config.profilesDir, 'profilesDir')
    return assertOutsideRayHome(join(profilesRoot, siteId), `siteProfileDir(${siteId})`)
  }

  getScreenshotsDir(): string {
    return assertOutsideRayHome(this.config.screenshotsDir, 'screenshotsDir')
  }

  private attachPageListeners(session: ManagedSiteSession, page: Page): void {
    page.setDefaultTimeout(this.config.defaultTimeoutMs)
    page.on('dialog', async (dialog) => {
      session.dismissedDialogs += 1
      await dialog.dismiss().catch(() => {})
    })
  }

  async ensureSession(
    rawSiteId: string,
    options: { readonly storageStateJson?: string } = {},
  ): Promise<{ readonly page: Page; readonly context: BrowserContext; readonly session: ManagedSiteSession }> {
    const siteId = normalizeSiteId(rawSiteId)
    const existing = this.sessions.get(siteId)
    if (existing !== undefined) {
      if (existing.page.isClosed()) {
        const pages = existing.context.pages()
        existing.page = pages.find(p => !p.isClosed()) ?? await existing.context.newPage()
        this.attachPageListeners(existing, existing.page)
      }
      await this.maybeInjectStorageState(existing, options.storageStateJson)
      return { page: existing.page, context: existing.context, session: existing }
    }

    const siteProfileDir = this.getSiteProfileDir(siteId)
    mkdirSync(siteProfileDir, { recursive: true })
    // Validate screenshotsDir outside RAY_HOME up front too.
    assertOutsideRayHome(this.config.screenshotsDir, 'screenshotsDir')

    const executablePath = this.resolveExecutablePath()
    if (executablePath === undefined) {
      throw new Error(
        'Chromium executable not found. Install Playwright Chromium or set executablePath in ray-browser-vault config.',
      )
    }
    const browsersPath = resolvePlaywrightBrowsersPath()

    const context = await chromium.launchPersistentContext(siteProfileDir, {
      executablePath,
      headless: this.config.headless,
      locale: 'zh-CN',
      timezoneId: 'Asia/Shanghai',
      viewport: { width: 1440, height: 900 },
      args: [
        '--disable-blink-features=AutomationControlled',
        '--no-first-run',
        '--no-default-browser-check',
      ],
      env: {
        ...process.env,
        TMPDIR: '/tmp',
        PLAYWRIGHT_BROWSERS_PATH: browsersPath,
      },
    })

    await context.addInitScript(() => {
      Object.defineProperty(navigator, 'webdriver', {
        get: () => undefined,
        configurable: true,
      })
    })

    const existingPages = context.pages()
    const page = existingPages[0] ?? await context.newPage()

    const session: ManagedSiteSession = {
      siteId,
      context,
      page,
      openSince: Date.now(),
      dismissedDialogs: 0,
    }
    this.attachPageListeners(session, page)
    context.on('page', (newPage) => {
      this.attachPageListeners(session, newPage)
    })
    context.on('close', () => {
      if (this.sessions.get(siteId) === session) {
        this.sessions.delete(siteId)
      }
    })

    this.sessions.set(siteId, session)
    await this.maybeInjectStorageState(session, options.storageStateJson)
    return { page, context, session }
  }

  private async maybeInjectStorageState(
    session: ManagedSiteSession,
    storageStateJson: string | undefined,
  ): Promise<void> {
    if (storageStateJson === undefined || storageStateJson.trim() === '') return
    const digest = `${storageStateJson.length}:${storageStateJson.slice(0, 16)}:${storageStateJson.slice(-16)}`
    if (session.injectedCookiesDigest === digest) return
    const parsed = parseStorageStateJson(storageStateJson)
    if (parsed.cookies.length > 0) {
      await session.context.addCookies(parsed.cookies.map(cookie => ({
        name: cookie.name,
        value: cookie.value,
        ...(cookie.domain !== undefined ? { domain: cookie.domain } : {}),
        ...(cookie.url !== undefined ? { url: cookie.url } : {}),
        ...(cookie.path !== undefined ? { path: cookie.path } : {}),
        ...(cookie.expires !== undefined ? { expires: cookie.expires } : {}),
        ...(cookie.httpOnly !== undefined ? { httpOnly: cookie.httpOnly } : {}),
        ...(cookie.secure !== undefined ? { secure: cookie.secure } : {}),
        ...(cookie.sameSite !== undefined ? { sameSite: cookie.sameSite } : {}),
      })))
    }
    session.injectedCookiesDigest = digest
  }

  getActiveSession(rawSiteId: string): ManagedSiteSession | undefined {
    const siteId = normalizeSiteId(rawSiteId)
    return this.sessions.get(siteId)
  }

  setPendingHandoff(rawSiteId: string, reason: string | undefined): void {
    const session = this.getActiveSession(rawSiteId)
    if (session !== undefined) {
      session.pendingHandoff = reason
    }
  }

  listActiveSessions(): ActiveSessionInfo[] {
    const items: ActiveSessionInfo[] = []
    for (const session of this.sessions.values()) {
      const url = session.page.isClosed() ? '' : session.page.url()
      items.push({
        siteId: session.siteId,
        url,
        title: '',
        openSince: session.openSince,
        dismissedDialogs: session.dismissedDialogs,
        ...(session.pendingHandoff !== undefined ? { pendingHandoff: session.pendingHandoff } : {}),
      })
    }
    items.sort((a, b) => a.siteId.localeCompare(b.siteId))
    return items
  }

  async closeSession(rawSiteId: string): Promise<boolean> {
    const siteId = normalizeSiteId(rawSiteId)
    const session = this.sessions.get(siteId)
    if (session === undefined) return false
    this.sessions.delete(siteId)
    await session.context.close().catch(() => {})
    return true
  }

  async disposeAll(): Promise<void> {
    const active = [...this.sessions.values()]
    this.sessions.clear()
    await Promise.all(active.map(session => session.context.close().catch(() => {})))
  }
}
