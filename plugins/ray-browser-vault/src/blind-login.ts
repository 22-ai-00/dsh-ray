import type { Locator, Page } from 'playwright-core'
import {
  captureSnapshot,
  dismissObstructions,
  humanClick,
  humanPause,
  humanType,
  type BrowserEngine,
  type PageSnapshot,
} from './browser-engine.js'
import { generateTotpCode } from './totp.js'
import {
  extractSecretsFromPayload,
  normalizeSiteId,
  redactSecretsFromText,
  type CredentialVaultStore,
  type VaultGrantPayload,
} from './vault.js'

export type BlindLoginStatus =
  | 'authenticated'
  | 'already_authenticated'
  | 'handoff_required'
  | 'missing_credentials'
  | 'failed'

export type HandoffReason =
  | 'captcha_or_antibot'
  | 'qr_login_required'
  | 'secondary_identifier_required'
  | 'password_required'
  | 'verification_code_required'
  | 'manual_review_required'

export interface BlindLoginResult {
  readonly status: BlindLoginStatus
  readonly siteId: string
  readonly reason?: HandoffReason
  readonly currentUrl: string
  readonly message: string
  readonly dismissedObstructions: number
  readonly dismissedDialogs: number
  readonly screenshotPath?: string
  readonly snapshot?: PageSnapshot
}

export interface BlindLoginOptions {
  readonly takeScreenshot?: boolean
  readonly overrideUrl?: string
}

interface DetectedChallenge {
  readonly reason: 'captcha_or_antibot' | 'qr_login_required'
  readonly detail: string
}

/**
 * Inspect the current page for CAPTCHA / anti-bot / QR challenges.
 * STRICT POLICY: NEVER click, solve, wait out, or bypass any anti-bot gate!
 */
export async function detectLoginChallenge(page: Page): Promise<DetectedChallenge | undefined> {
  return await page.evaluate(() => {
    const isVisible = (el: Element | null): boolean => {
      if (!(el instanceof HTMLElement)) return false
      const style = window.getComputedStyle(el)
      if (style.display === 'none' || style.visibility === 'hidden') return false
      const rect = el.getBoundingClientRect()
      return rect.width > 4 && rect.height > 4
    }

    const captchaSelectors = [
      'iframe[src*="arkoselabs" i]',
      'iframe[src*="funcaptcha" i]',
      'iframe[src*="recaptcha" i]',
      'iframe[src*="hcaptcha" i]',
      'iframe[src*="challenges.cloudflare.com" i]',
      '.g-recaptcha',
      '#g-recaptcha',
      '.h-captcha',
      '.cf-turnstile',
      'input[name="cf-turnstile-response"]',
      '#arkose',
      '[data-testid*="arkose" i]',
      '[data-testid*="captcha" i]',
      '[id*="captcha" i]',
      '[class*="captcha" i]',
    ]
    for (const selector of captchaSelectors) {
      const el = document.querySelector(selector)
      if (el !== null && (selector.startsWith('iframe') || selector.startsWith('input') || isVisible(el))) {
        return {
          reason: 'captcha_or_antibot' as const,
          detail: `Detected anti-bot/CAPTCHA element (${selector}).`,
        }
      }
    }

    const bodyText = (document.body?.innerText ?? '').slice(0, 2_500)
    const captchaTextPattern = /(verify you are human|complete the captcha|arkose|funcaptcha|cloudflare turnstile|human verification|i am not a robot|请完成.*验证|人机验证|安全验证.*滑块)/iu
    if (captchaTextPattern.test(bodyText)) {
      return {
        reason: 'captcha_or_antibot' as const,
        detail: 'Detected human verification / CAPTCHA prompt on page.',
      }
    }

    const hasNormalInput = document.querySelector('input[type="password"], input[autocomplete="username"], input[name="text"], input[autocomplete="one-time-code"]') !== null
    if (!hasNormalInput && /(scan.*qr code|扫码登录|二维码登录)/iu.test(bodyText)) {
      return {
        reason: 'qr_login_required' as const,
        detail: 'Detected QR code login prompt without credential form.',
      }
    }

    return undefined
  }).catch(() => undefined)
}

async function isAuthenticatedPage(page: Page, siteId: string, loginUrl: string): Promise<boolean> {
  return await page.evaluate(({ id, login }: { id: string; login: string }) => {
    const authMarkers = [
      '[data-testid="SideNav_AccountSwitcher_Button"]',
      '[data-testid="AppTabBar_Home_Link"]',
      '[data-testid="primaryColumn"] [data-testid="tweetTextarea_0"]',
      '[data-authenticated="true"]',
      'meta[name="user-login"][content]:not([content=""])',
    ]
    for (const sel of authMarkers) {
      if (document.querySelector(sel) !== null) return true
    }

    const currentUrl = window.location.href
    const pathname = window.location.pathname.toLowerCase()
    const onLoginPath = pathname.includes('/login')
      || pathname.includes('/i/flow/')
      || pathname.includes('/signin')
      || pathname.includes('/sign-in')
      || pathname.includes('/session')
      || pathname.includes('/challenge')
      || pathname.includes('/2fa')
      || pathname.includes('/two-factor')

    if (onLoginPath) return false
    if (id === 'x' && pathname === '/home') return true
    if (currentUrl !== login && document.querySelector('input[type="password"]') === null) {
      // Check for common authenticated indicators when redirected away from login URL.
      if (document.querySelector('[data-testid="user-menu"], [aria-label*="Account" i], [aria-label*="Profile" i]') !== null) {
        return true
      }
    }
    return false
  }, { id: siteId, login: loginUrl }).catch(() => false)
}

async function findFirstVisible(page: Page, selectors: readonly string[]): Promise<Locator | undefined> {
  for (const selector of selectors) {
    const locator = page.locator(selector).first()
    const visible = await locator.isVisible().catch(() => false)
    if (visible) return locator
  }
  return undefined
}

async function advanceForm(
  page: Page,
  inputLocator: Locator,
  buttonSelectors: readonly string[],
  fastMode: boolean,
): Promise<void> {
  const button = await findFirstVisible(page, buttonSelectors)
  if (button !== undefined) {
    await humanClick(button, { fastMode })
  } else {
    await inputLocator.press('Enter')
    await humanPause(120, 260, fastMode)
  }
  await page.waitForLoadState('domcontentloaded', { timeout: 5_000 }).catch(() => {})
  await humanPause(220, 420, fastMode)
}

const USERNAME_SELECTORS = [
  'input[autocomplete="username"]',
  'input[name="text"]',
  'input[name="login"]',
  'input[name="username"]',
  'input[type="email"]',
] as const

const SECONDARY_OR_CODE_SELECTORS = [
  'input[data-testid="ocfEnterTextTextInput"]',
  'input[autocomplete="one-time-code"]',
  'input[name="verfication_code"]',
  'input[name="verification_code"]',
  'input[name="otp"]',
  'input[name="totp"]',
  'input[name="code"]',
] as const

const PASSWORD_SELECTORS = [
  'input[name="password"]',
  'input[type="password"]',
  'input[autocomplete="current-password"]',
] as const

const NEXT_BUTTON_SELECTORS = [
  '[role="button"]:has-text("Next")',
  'button:has-text("Next")',
  'button:has-text("下一步")',
  '[role="button"]:has-text("下一步")',
  'button:has-text("Continue")',
  'button:has-text("继续")',
  'button[type="submit"]',
] as const

const LOGIN_SUBMIT_SELECTORS = [
  '[data-testid="LoginForm_Login_Button"]',
  'button[type="submit"]',
  '[role="button"]:has-text("Log in")',
  'button:has-text("Log in")',
  'button:has-text("Sign in")',
  'button:has-text("登录")',
  '[role="button"]:has-text("登录")',
] as const

const VERIFY_SUBMIT_SELECTORS = [
  '[data-testid="ocfEnterTextNextButton"]',
  'button[type="submit"]',
  'button:has-text("Next")',
  'button:has-text("Verify")',
  'button:has-text("Submit")',
  'button:has-text("下一步")',
  'button:has-text("验证")',
  'button:has-text("确认")',
] as const

async function buildHandoffResult(
  engine: BrowserEngine,
  page: Page,
  siteId: string,
  reason: HandoffReason,
  message: string,
  dismissedObstructions: number,
  dismissedDialogs: number,
  secrets: readonly (string | undefined)[],
  takeScreenshot: boolean,
): Promise<BlindLoginResult> {
  engine.setPendingHandoff(siteId, reason)
  const snapshot = await captureSnapshot(page, siteId, {
    dismissedDialogs,
    screenshotsDir: engine.getScreenshotsDir(),
    takeScreenshot,
    redactSecrets: secrets,
  })
  return {
    status: 'handoff_required',
    siteId,
    reason,
    currentUrl: snapshot.url,
    message: redactSecretsFromText(message, secrets),
    dismissedObstructions,
    dismissedDialogs,
    ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
    snapshot,
  }
}

async function runPostPasswordAndTotpSteps(
  engine: BrowserEngine,
  page: Page,
  record: VaultGrantPayload,
  loginUrl: string,
  secrets: (string | undefined)[],
  counters: { obstructions: number; dialogs: () => number },
  takeScreenshot: boolean,
): Promise<BlindLoginResult> {
  const fastMode = engine.getConfig().fastMode

  // Run up to 4 state transitions (handles secondary -> password -> 2FA -> authenticated).
  for (let round = 0; round < 4; round += 1) {
    const dismissed = await dismissObstructions(page, { fastMode })
    counters.obstructions += dismissed.dismissedCount

    const challenge = await detectLoginChallenge(page)
    if (challenge !== undefined) {
      return await buildHandoffResult(
        engine,
        page,
        record.siteId,
        challenge.reason,
        `${challenge.detail} Automated bypass is prohibited; please complete the verification manually and then continue.`,
        counters.obstructions,
        counters.dialogs(),
        secrets,
        takeScreenshot,
      )
    }

    if (await isAuthenticatedPage(page, record.siteId, loginUrl)) {
      engine.setPendingHandoff(record.siteId, undefined)
      const snapshot = await captureSnapshot(page, record.siteId, {
        dismissedDialogs: counters.dialogs(),
        screenshotsDir: engine.getScreenshotsDir(),
        takeScreenshot,
        redactSecrets: secrets,
      })
      return {
        status: 'authenticated',
        siteId: record.siteId,
        currentUrl: snapshot.url,
        message: `Successfully authenticated "${record.siteId}" using double-blind vault credentials.`,
        dismissedObstructions: counters.obstructions,
        dismissedDialogs: counters.dialogs(),
        ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
        snapshot,
      }
    }

    // Step 2: Password field
    const passwordInput = await findFirstVisible(page, PASSWORD_SELECTORS)
    if (passwordInput !== undefined) {
      if (record.password === undefined || record.password === '') {
        return await buildHandoffResult(
          engine,
          page,
          record.siteId,
          'password_required',
          `Site "${record.siteId}" requires a password, but none is stored in the vault. Update it via Web UI or Feishu blind card.`,
          counters.obstructions,
          counters.dialogs(),
          secrets,
          takeScreenshot,
        )
      }
      await humanType(passwordInput, record.password, { secret: true, fastMode })
      await advanceForm(page, passwordInput, LOGIN_SUBMIT_SELECTORS, fastMode)
      continue
    }

    // Step 1.5 / Step 3: X unusual-login check OR 2FA / TOTP / verification code input
    const challengeInput = await findFirstVisible(page, SECONDARY_OR_CODE_SELECTORS)
    if (challengeInput !== undefined) {
      const pageText = await page.evaluate(() => (document.body?.innerText ?? '').slice(0, 1_500)).catch(() => '')
      const isCodeInput = await challengeInput.evaluate((el) => {
        const ac = (el.getAttribute('autocomplete') ?? '').toLowerCase()
        const name = (el.getAttribute('name') ?? '').toLowerCase()
        const inputMode = (el.getAttribute('inputmode') ?? '').toLowerCase()
        return ac === 'one-time-code'
          || name.includes('verfication')
          || name.includes('verification')
          || name.includes('otp')
          || name.includes('totp')
          || inputMode === 'numeric'
      }).catch(() => false)

      const looksLikeSecondaryCheck = !isCodeInput
        && /(unusual login|enter your phone number or username|phone number or username|confirm your identity|输入.*手机号或用户名|异常登录)/iu.test(pageText)
        && !/(verification code|authenticator|two-factor|2fa|one-time|验证码|身份验证器|两步验证)/iu.test(pageText)

      if (looksLikeSecondaryCheck) {
        if (record.secondaryIdentifier !== undefined && record.secondaryIdentifier.trim() !== '') {
          await humanType(challengeInput, record.secondaryIdentifier.trim(), { fastMode })
          await advanceForm(page, challengeInput, VERIFY_SUBMIT_SELECTORS, fastMode)
          continue
        }
        return await buildHandoffResult(
          engine,
          page,
          record.siteId,
          'secondary_identifier_required',
          `Site "${record.siteId}" requested a secondary identifier (e.g. @handle or phone). Provide it via browser_vault_submit_verification_code or store secondaryIdentifier in the vault.`,
          counters.obstructions,
          counters.dialogs(),
          secrets,
          takeScreenshot,
        )
      }

      // 2FA / TOTP step
      const looksLikeSmsOrEmailOnly = /(we sent.*code|email.*code|sms.*code|text message|发送.*验证码|短信验证码|邮箱验证码)/iu.test(pageText)
        && !/(authenticator|totp|verification app|身份验证器|验证器应用)/iu.test(pageText)

      if (!looksLikeSmsOrEmailOnly && record.totpSecret !== undefined && record.totpSecret.trim() !== '') {
        // Compute RFC 6238 code strictly inside Host memory; NEVER log or return it.
        const totpCode = generateTotpCode(record.totpSecret)
        secrets.push(totpCode)
        await humanType(challengeInput, totpCode, { secret: true, fastMode })
        await advanceForm(page, challengeInput, VERIFY_SUBMIT_SELECTORS, fastMode)
        continue
      }

      return await buildHandoffResult(
        engine,
        page,
        record.siteId,
        'verification_code_required',
        `Site "${record.siteId}" requires a verification code (2FA/SMS/email). Ask the owner for the code and call browser_vault_submit_verification_code.`,
        counters.obstructions,
        counters.dialogs(),
        secrets,
        takeScreenshot,
      )
    }

    // No known input visible; wait briefly in case an SPA transition is still settling.
    await humanPause(250, 450, fastMode)
    if (await isAuthenticatedPage(page, record.siteId, loginUrl)) {
      engine.setPendingHandoff(record.siteId, undefined)
      const snapshot = await captureSnapshot(page, record.siteId, {
        dismissedDialogs: counters.dialogs(),
        screenshotsDir: engine.getScreenshotsDir(),
        takeScreenshot,
        redactSecrets: secrets,
      })
      return {
        status: 'authenticated',
        siteId: record.siteId,
        currentUrl: snapshot.url,
        message: `Successfully authenticated "${record.siteId}".`,
        dismissedObstructions: counters.obstructions,
        dismissedDialogs: counters.dialogs(),
        ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
        snapshot,
      }
    }
    break
  }

  return await buildHandoffResult(
    engine,
    page,
    record.siteId,
    'manual_review_required',
    `Login flow for "${record.siteId}" did not reach a confirmed authenticated state automatically. Inspect the page snapshot or complete remaining verification manually.`,
    counters.obstructions,
    counters.dialogs(),
    secrets,
    takeScreenshot,
  )
}

/**
 * Perform a multi-step double-blind login for `rawSiteId` directly inside Host memory.
 * Secrets (`password`, `totpSecret`, `storageStateJson`) never enter logs or return values.
 */
export async function blindLoginSite(
  engine: BrowserEngine,
  vault: CredentialVaultStore,
  rawSiteId: string,
  options: BlindLoginOptions = {},
): Promise<BlindLoginResult> {
  const siteId = normalizeSiteId(rawSiteId)
  const record = await vault.readSecretRecordForHostUse(siteId)
  if (record === undefined) {
    return {
      status: 'missing_credentials',
      siteId,
      currentUrl: '',
      message: `No credentials stored for site "${siteId}". Request credentials via browser_vault_request_credentials or the Browser Vault Web UI.`,
      dismissedObstructions: 0,
      dismissedDialogs: 0,
    }
  }

  const secrets = extractSecretsFromPayload(record)
  const takeScreenshot = options.takeScreenshot ?? false
  const fastMode = engine.getConfig().fastMode
  const targetLoginUrl = options.overrideUrl?.trim() || record.loginUrl

  try {
    const { page, session } = await engine.ensureSession(
      siteId,
      record.storageStateJson !== undefined ? { storageStateJson: record.storageStateJson } : {},
    )
    const counters = {
      obstructions: 0,
      dialogs: () => session.dismissedDialogs,
    }

    // For real x.com, probe /home first to check if persistent profile is already logged in.
    const isRealXUrl = /^https:\/\/(x|twitter)\.com\//iu.test(targetLoginUrl)
    if (isRealXUrl) {
      await page.goto('https://x.com/home', { waitUntil: 'domcontentloaded' }).catch(() => {})
      await humanPause(200, 400, fastMode)
      const dismissedHome = await dismissObstructions(page, { fastMode })
      counters.obstructions += dismissedHome.dismissedCount
      if (await isAuthenticatedPage(page, siteId, targetLoginUrl)) {
        engine.setPendingHandoff(siteId, undefined)
        const snapshot = await captureSnapshot(page, siteId, {
          dismissedDialogs: counters.dialogs(),
          screenshotsDir: engine.getScreenshotsDir(),
          takeScreenshot,
          redactSecrets: secrets,
        })
        return {
          status: 'already_authenticated',
          siteId,
          currentUrl: snapshot.url,
          message: `Persistent profile for "${siteId}" is already authenticated.`,
          dismissedObstructions: counters.obstructions,
          dismissedDialogs: counters.dialogs(),
          ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
          snapshot,
        }
      }
    }

    // Navigate to loginUrl
    await page.goto(targetLoginUrl, { waitUntil: 'domcontentloaded' })
    await humanPause(200, 420, fastMode)
    const initialDismiss = await dismissObstructions(page, { fastMode })
    counters.obstructions += initialDismiss.dismissedCount

    // Check if loginUrl itself redirected or rendered an authenticated view (e.g. persistent cookies retained)
    if (await isAuthenticatedPage(page, siteId, targetLoginUrl)) {
      engine.setPendingHandoff(siteId, undefined)
      const snapshot = await captureSnapshot(page, siteId, {
        dismissedDialogs: counters.dialogs(),
        screenshotsDir: engine.getScreenshotsDir(),
        takeScreenshot,
        redactSecrets: secrets,
      })
      return {
        status: 'already_authenticated',
        siteId,
        currentUrl: snapshot.url,
        message: `Persistent profile for "${siteId}" is already authenticated.`,
        dismissedObstructions: counters.obstructions,
        dismissedDialogs: counters.dialogs(),
        ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
        snapshot,
      }
    }

    // Check challenge before touching inputs
    const earlyChallenge = await detectLoginChallenge(page)
    if (earlyChallenge !== undefined) {
      return await buildHandoffResult(
        engine,
        page,
        siteId,
        earlyChallenge.reason,
        `${earlyChallenge.detail} Automated bypass is prohibited; please complete verification manually.`,
        counters.obstructions,
        counters.dialogs(),
        secrets,
        takeScreenshot,
      )
    }

    // Step 1: Username input
    const usernameInput = await findFirstVisible(page, USERNAME_SELECTORS)
    if (usernameInput !== undefined && record.username.trim() !== '') {
      await humanType(usernameInput, record.username.trim(), { fastMode })
      // If password input is already visible on the same screen (single-step form like GitHub),
      // let runPostPasswordAndTotpSteps fill password and submit together.
      const passwordAlreadyVisible = (await findFirstVisible(page, PASSWORD_SELECTORS)) !== undefined
      if (!passwordAlreadyVisible) {
        await advanceForm(page, usernameInput, NEXT_BUTTON_SELECTORS, fastMode)
      }
    }

    return await runPostPasswordAndTotpSteps(
      engine,
      page,
      record,
      targetLoginUrl,
      secrets,
      counters,
      takeScreenshot,
    )
  } catch (error) {
    const rawMsg = error instanceof Error ? error.message : String(error)
    return {
      status: 'failed',
      siteId,
      currentUrl: '',
      message: redactSecretsFromText(`Blind login failed for "${siteId}": ${rawMsg}`, secrets),
      dismissedObstructions: 0,
      dismissedDialogs: 0,
    }
  }
}

/**
 * Complete a paused verification handoff (SMS/email OTP or secondary @handle/phone)
 * without exposing stored password/TOTP secrets.
 */
export async function submitVerificationCodeForSite(
  engine: BrowserEngine,
  vault: CredentialVaultStore,
  rawSiteId: string,
  code: string,
  options: { readonly takeScreenshot?: boolean } = {},
): Promise<BlindLoginResult> {
  const siteId = normalizeSiteId(rawSiteId)
  const trimmedCode = code.trim()
  if (trimmedCode === '') {
    return {
      status: 'failed',
      siteId,
      currentUrl: '',
      message: 'Verification code / secondary identifier cannot be empty.',
      dismissedObstructions: 0,
      dismissedDialogs: 0,
    }
  }
  const session = engine.getActiveSession(siteId)
  if (session === undefined || session.page.isClosed()) {
    return {
      status: 'failed',
      siteId,
      currentUrl: '',
      message: `No active browser session for "${siteId}" awaiting verification. Run browser_vault_blind_login first.`,
      dismissedObstructions: 0,
      dismissedDialogs: 0,
    }
  }

  const record = await vault.readSecretRecordForHostUse(siteId)
  const secrets = [...extractSecretsFromPayload(record), trimmedCode]
  const page = session.page
  const fastMode = engine.getConfig().fastMode
  const takeScreenshot = options.takeScreenshot ?? false
  const counters = {
    obstructions: 0,
    dialogs: () => session.dismissedDialogs,
  }

  try {
    const challenge = await detectLoginChallenge(page)
    if (challenge !== undefined) {
      return await buildHandoffResult(
        engine,
        page,
        siteId,
        challenge.reason,
        `${challenge.detail} Cannot submit verification code while a CAPTCHA/anti-bot challenge is active.`,
        counters.obstructions,
        counters.dialogs(),
        secrets,
        takeScreenshot,
      )
    }

    const input = await findFirstVisible(page, [...SECONDARY_OR_CODE_SELECTORS, 'input[type="text"]', 'input[type="tel"]'])
    if (input === undefined) {
      return await buildHandoffResult(
        engine,
        page,
        siteId,
        'manual_review_required',
        `Could not locate an active verification input on the current page for "${siteId}".`,
        counters.obstructions,
        counters.dialogs(),
        secrets,
        takeScreenshot,
      )
    }

    await humanType(input, trimmedCode, { secret: true, fastMode })
    await advanceForm(page, input, VERIFY_SUBMIT_SELECTORS, fastMode)

    if (record !== undefined) {
      return await runPostPasswordAndTotpSteps(
        engine,
        page,
        record,
        record.loginUrl,
        secrets,
        counters,
        takeScreenshot,
      )
    }

    const snapshot = await captureSnapshot(page, siteId, {
      dismissedDialogs: counters.dialogs(),
      screenshotsDir: engine.getScreenshotsDir(),
      takeScreenshot,
      redactSecrets: secrets,
    })
    return {
      status: 'authenticated',
      siteId,
      currentUrl: snapshot.url,
      message: `Submitted verification input for "${siteId}".`,
      dismissedObstructions: counters.obstructions,
      dismissedDialogs: counters.dialogs(),
      ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
      snapshot,
    }
  } catch (error) {
    const rawMsg = error instanceof Error ? error.message : String(error)
    return {
      status: 'failed',
      siteId,
      currentUrl: page.isClosed() ? '' : redactSecretsFromText(page.url(), secrets),
      message: redactSecretsFromText(`Verification submission failed for "${siteId}": ${rawMsg}`, secrets),
      dismissedObstructions: counters.obstructions,
      dismissedDialogs: counters.dialogs(),
    }
  }
}
