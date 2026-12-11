import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { mkdtempSync, readdirSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import type { CredentialKey, CredentialRecord, CredentialRecordEntry } from '@deepseek-ai/dsh-credentials'
import type { ToolDefinition, ToolRunContext, ToolsService } from '@deepseek-ai/dsh-tools'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import {
  BrowserEngine,
  CredentialVaultStore,
  blindLoginSite,
  discoverChromiumExecutable,
  dismissObstructions,
  generateTotpCode,
  registerBrowserVaultTools,
  submitVerificationCodeForSite,
} from '../src/index.ts'

class InMemoryCredentials {
  private readonly records = new Map<string, CredentialRecord>()
  async readRecord(key: CredentialKey): Promise<CredentialRecord | undefined> {
    const val = this.records.get(String(key))
    return val === undefined ? undefined : structuredClone(val)
  }
  async listRecords(): Promise<readonly CredentialRecordEntry[]> {
    return [...this.records.entries()].map(([key, record]) => ({ key: key as CredentialKey, kind: record.kind }))
  }
  async modifyRecord(
    key: CredentialKey,
    mutate: (current: CredentialRecord | undefined) => Promise<CredentialRecord | undefined>,
  ): Promise<CredentialRecord | undefined> {
    const current = await this.readRecord(key)
    const next = await mutate(current)
    if (next !== undefined) {
      this.records.set(String(key), structuredClone(next))
      return structuredClone(next)
    }
    return current
  }
  async deleteRecord(key: CredentialKey): Promise<void> {
    this.records.delete(String(key))
  }
}

const EXPECTED_USERNAME = 'alice.e2e@example.com'
const EXPECTED_SECONDARY = '@alice_e2e_handle'
const EXPECTED_PASSWORD = 'VaultE2E!Secret#2026'
const EXPECTED_TOTP_SECRET = 'JBSWY3DPEHPK3PXP'
const EXPECTED_SMS_CODE = '739184'

function validTotpCandidates(secret: string, nowMs = Date.now()): Set<string> {
  return new Set([
    generateTotpCode(secret, { nowMs: nowMs - 30_000 }),
    generateTotpCode(secret, { nowMs }),
    generateTotpCode(secret, { nowMs: nowMs + 30_000 }),
  ])
}

async function readBody(req: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = []
  for await (const chunk of req) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk)
  }
  return Buffer.concat(chunks).toString('utf8')
}

function sendHtml(res: ServerResponse, html: string, headers: Record<string, string> = {}): void {
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', ...headers })
  res.end(html)
}

function createMockXServer(): {
  server: Server
  state: { appBarCloseClicked: boolean; captchaClicked: boolean; cookieAccepted: boolean }
} {
  const state = {
    appBarCloseClicked: false,
    captchaClicked: false,
    cookieAccepted: false,
  }

  const server = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    const cookieHeader = req.headers.cookie ?? ''
    const hasAuthCookie = cookieHeader.includes('x_auth_session=valid_session_token')

    if (url.pathname === '/api/app-bar-close-clicked') {
      state.appBarCloseClicked = true
      res.writeHead(200).end('recorded')
      return
    }
    if (url.pathname === '/api/cookie-accepted') {
      state.cookieAccepted = true
      res.writeHead(200).end('ok')
      return
    }
    if (url.pathname === '/api/captcha-clicked') {
      state.captchaClicked = true
      res.writeHead(200).end('recorded')
      return
    }

    // (a) Cookie banner + promo modal + native alert()
    if (url.pathname === '/promo') {
      sendHtml(res, `<!doctype html>
<html>
<head><title>Promo & Popups Page</title></head>
<body>
  <main><h1>Clean Content Ready</h1><p id="status">Main article body</p></main>
  <div id="cookie-banner" style="position:fixed;bottom:0;left:0;right:0;padding:16px;background:#eee;">
    <span>We use cookies for analytics and privacy consent.</span>
    <button id="onetrust-accept-btn-handler" onclick="document.getElementById('cookie-banner').style.display='none'; fetch('/api/cookie-accepted')">Accept all cookies</button>
  </div>
  <div role="dialog" aria-modal="true" id="promo-modal" style="position:fixed;top:40px;left:40px;padding:24px;background:#fff;border:1px solid #999;">
    <h2>Subscribe to newsletter</h2>
    <button aria-label="Close" onclick="document.getElementById('promo-modal').style.display='none'">X</button>
  </div>
  <script>
    setTimeout(() => { window.alert('Blocking promo alert!'); }, 30);
  </script>
</body>
</html>`)
      return
    }

    // (b) X-style 4-step login inside [role="dialog"] with [data-testid="app-bar-close"]
    if (url.pathname === '/i/flow/login') {
      if (hasAuthCookie) {
        res.writeHead(302, { location: '/home' }).end()
        return
      }
      sendHtml(res, `<!doctype html>
<html>
<head><title>Log in to X</title></head>
<body>
  <div data-testid="BottomBar" id="x-cookie-bar" style="position:fixed;bottom:0;left:0;right:0;padding:12px;background:#ddd;">
    <span>Cookies notice</span>
    <button onclick="document.getElementById('x-cookie-bar').style.display='none'; fetch('/api/cookie-accepted')">Accept all cookies</button>
  </div>
  <div role="dialog" aria-modal="true" id="x-login-dialog" style="padding:24px;border:1px solid #333;max-width:480px;margin:40px auto;">
    <button data-testid="app-bar-close" aria-label="Close" onclick="fetch('/api/app-bar-close-clicked'); document.getElementById('x-login-dialog').innerHTML='<p>CLOSED_BY_MISTAKE</p>';">Close</button>
    <div id="step-container">
      <h2>Sign in to X</h2>
      <input autocomplete="username" name="text" type="text" placeholder="Phone, email, or username" />
      <button type="button" id="next-btn" onclick="submitStep1()">Next</button>
    </div>
  </div>
  <script>
    async function submitStep1() {
      const username = document.querySelector('input[autocomplete="username"]').value;
      const r = await fetch('/api/x-login/step1', { method: 'POST', body: JSON.stringify({ username }) });
      if (!r.ok) { document.getElementById('step-container').innerHTML = '<p>Bad username</p>'; return; }
      document.getElementById('step-container').innerHTML = \`
        <h2>Enter your phone number or username</h2>
        <p>There was unusual login activity on your account. Confirm your identity.</p>
        <input data-testid="ocfEnterTextTextInput" name="text" type="text" placeholder="@handle" />
        <button data-testid="ocfEnterTextNextButton" type="button" onclick="submitStep15()">Next</button>
      \`;
    }
    async function submitStep15() {
      const secondary = document.querySelector('input[data-testid="ocfEnterTextTextInput"]').value;
      const r = await fetch('/api/x-login/step15', { method: 'POST', body: JSON.stringify({ secondary }) });
      if (!r.ok) { document.getElementById('step-container').innerHTML = '<p>Bad secondary</p>'; return; }
      document.getElementById('step-container').innerHTML = \`
        <h2>Enter your password</h2>
        <input name="password" type="password" autocomplete="current-password" />
        <button data-testid="LoginForm_Login_Button" type="button" onclick="submitStep2()">Log in</button>
      \`;
    }
    async function submitStep2() {
      const password = document.querySelector('input[name="password"]').value;
      const r = await fetch('/api/x-login/step2', { method: 'POST', body: JSON.stringify({ password }) });
      if (!r.ok) { document.getElementById('step-container').innerHTML = '<p>Bad password</p>'; return; }
      document.getElementById('step-container').innerHTML = \`
        <h2>Enter your verification code</h2>
        <p>Use your authenticator app (2FA) to generate a one-time code.</p>
        <input data-testid="ocfEnterTextTextInput" autocomplete="one-time-code" name="verfication_code" type="text" inputmode="numeric" />
        <button data-testid="ocfEnterTextNextButton" type="button" onclick="submitStep3()">Next</button>
      \`;
    }
    async function submitStep3() {
      const code = document.querySelector('input[autocomplete="one-time-code"]').value;
      const r = await fetch('/api/x-login/step3', { method: 'POST', body: JSON.stringify({ code }) });
      if (!r.ok) { document.getElementById('step-container').innerHTML = '<p>Invalid TOTP code</p>'; return; }
      window.location.href = '/home';
    }
  </script>
</body>
</html>`)
      return
    }

    if (url.pathname === '/api/x-login/step1' && req.method === 'POST') {
      const { username } = JSON.parse(await readBody(req)) as { username: string }
      res.writeHead(username === EXPECTED_USERNAME ? 200 : 401).end(username === EXPECTED_USERNAME ? 'ok' : 'bad')
      return
    }
    if (url.pathname === '/api/x-login/step15' && req.method === 'POST') {
      const { secondary } = JSON.parse(await readBody(req)) as { secondary: string }
      res.writeHead(secondary === EXPECTED_SECONDARY ? 200 : 401).end(secondary === EXPECTED_SECONDARY ? 'ok' : 'bad')
      return
    }
    if (url.pathname === '/api/x-login/step2' && req.method === 'POST') {
      const { password } = JSON.parse(await readBody(req)) as { password: string }
      res.writeHead(password === EXPECTED_PASSWORD ? 200 : 401).end(password === EXPECTED_PASSWORD ? 'ok' : 'bad')
      return
    }
    if (url.pathname === '/api/x-login/step3' && req.method === 'POST') {
      const { code } = JSON.parse(await readBody(req)) as { code: string }
      const valid = validTotpCandidates(EXPECTED_TOTP_SECRET).has(code)
      if (!valid) {
        res.writeHead(401).end('bad-totp')
        return
      }
      res.writeHead(200, {
        'set-cookie': 'x_auth_session=valid_session_token; Path=/; HttpOnly; Max-Age=3600',
      }).end('authenticated')
      return
    }

    // Authenticated home page
    if (url.pathname === '/home') {
      if (!hasAuthCookie) {
        res.writeHead(302, { location: '/i/flow/login' }).end()
        return
      }
      sendHtml(res, `<!doctype html>
<html>
<head><title>Home / X</title></head>
<body>
  <nav>
    <a data-testid="AppTabBar_Home_Link" href="/home">Home</a>
    <button data-testid="SideNav_AccountSwitcher_Button">Alice Account</button>
  </nav>
  <main data-authenticated="true">
    <h1>Welcome back to your X timeline</h1>
  </main>
</body>
</html>`)
      return
    }

    // SMS handoff flow
    if (url.pathname === '/sms-login') {
      sendHtml(res, `<!doctype html>
<html>
<head><title>SMS Verification</title></head>
<body>
  <div id="sms-box">
    <h2>We sent an SMS verification code to your phone</h2>
    <input autocomplete="one-time-code" name="verification_code" type="text" />
    <button type="button" onclick="submitSms()">Verify</button>
  </div>
  <script>
    async function submitSms() {
      const code = document.querySelector('input[name="verification_code"]').value;
      const r = await fetch('/api/sms-verify', { method: 'POST', body: JSON.stringify({ code }) });
      if (r.ok) window.location.href = '/home';
    }
  </script>
</body>
</html>`)
      return
    }
    if (url.pathname === '/api/sms-verify' && req.method === 'POST') {
      const { code } = JSON.parse(await readBody(req)) as { code: string }
      if (code === EXPECTED_SMS_CODE) {
        res.writeHead(200, { 'set-cookie': 'x_auth_session=valid_session_token; Path=/; HttpOnly; Max-Age=3600' }).end('ok')
      } else {
        res.writeHead(401).end('bad')
      }
      return
    }

    // (d) CAPTCHA / anti-bot challenge page
    if (url.pathname === '/captcha-login') {
      sendHtml(res, `<!doctype html>
<html>
<head><title>Security Check</title></head>
<body>
  <main>
    <h2>Verify you are human</h2>
    <div class="cf-turnstile" data-testid="arkose-captcha">
      <button id="captcha-trap" onclick="fetch('/api/captcha-clicked')">Click to solve CAPTCHA</button>
    </div>
  </main>
</body>
</html>`)
      return
    }

    // (f) Echoing rejected TOTP code in inline DOM error banner (defense-in-depth redaction test)
    if (url.pathname === '/totp-echo-reject') {
      sendHtml(res, `<!doctype html>
<html>
<head><title>2FA Reject Echo</title></head>
<body>
  <div id="totp-box">
    <h2>Enter your authenticator app 2FA verification code</h2>
    <input data-testid="ocfEnterTextTextInput" autocomplete="one-time-code" name="verfication_code" type="text" inputmode="numeric" />
    <button data-testid="ocfEnterTextNextButton" type="button" onclick="rejectEcho()">Verify</button>
  </div>
  <script>
    function rejectEcho() {
      const code = document.querySelector('input[autocomplete="one-time-code"]').value;
      document.getElementById('totp-box').innerHTML = '<p id="err">Code ' + code + ' is invalid</p>';
    }
  </script>
</body>
</html>`)
      return
    }

    res.writeHead(404).end('not found')
  })

  return { server, state }
}

describe('Playwright E2E: double-blind X login, popups, persistence, CAPTCHA handoff & RAY_HOME isolation', () => {
  let mockServer: Server
  let serverState: { appBarCloseClicked: boolean; captchaClicked: boolean; cookieAccepted: boolean }
  let baseUrl = ''
  let tempRoot = ''
  let profilesDir = ''
  let screenshotsDir = ''
  let fakeRayHome = ''
  let prevRayHome: string | undefined

  beforeAll(async () => {
    tempRoot = mkdtempSync(join(tmpdir(), 'rbv-e2e-'))
    profilesDir = join(tempRoot, 'browser-profiles')
    screenshotsDir = join(tempRoot, 'shots')
    fakeRayHome = join(tempRoot, 'isolated-ray-home')
    mkdtempSync(join(tempRoot, 'ensure-'))
    // Create empty RAY_HOME dir so we can assert zero files are written to it.
    const { mkdirSync } = await import('node:fs')
    mkdirSync(fakeRayHome, { recursive: true })
    prevRayHome = process.env['RAY_HOME']
    process.env['RAY_HOME'] = fakeRayHome

    const created = createMockXServer()
    mockServer = created.server
    serverState = created.state
    await new Promise<void>((resolveListen) => {
      mockServer.listen(0, '127.0.0.1', () => resolveListen())
    })
    const addr = mockServer.address()
    if (addr === null || typeof addr === 'string') {
      throw new Error('Failed to bind local mock HTTP server')
    }
    baseUrl = `http://127.0.0.1:${addr.port}`
  })

  afterAll(async () => {
    if (prevRayHome === undefined) delete process.env['RAY_HOME']
    else process.env['RAY_HOME'] = prevRayHome
    await new Promise<void>(resolveClose => mockServer.close(() => resolveClose()))
    rmSync(tempRoot, { recursive: true, force: true })
  })

  it('auto-discovers a working Chromium executable on disk', () => {
    const executable = discoverChromiumExecutable()
    expect(executable).toBeTruthy()
  })

  it('runs full E2E: (a) popups+alert, (b) X 4-step dialog login, (c) persistent profile, (d) CAPTCHA handoff, (e) zero RAY_HOME & zero secret leakage', async () => {
    const creds = new InMemoryCredentials()
    const ctx = {
      logger: { info: () => {}, warn: () => {}, error: () => {} },
      get: (svc: string) => (svc === 'credentials' ? creds : undefined),
    } as unknown as Context

    const vault = new CredentialVaultStore(ctx)
    const engine = new BrowserEngine({
      headless: true,
      profilesDir,
      screenshotsDir,
      fastMode: true,
      defaultTimeoutMs: 15_000,
    })

    const toolMap = new Map<string, ToolDefinition>()
    const disposeTools = registerBrowserVaultTools(
      ctx,
      { register: (d: ToolDefinition) => { toolMap.set(d.name, d); return () => {} } } as unknown as ToolsService,
      vault,
      engine,
    )
    const execCtx = { signal: new AbortController().signal } as unknown as ToolRunContext

    try {
      // (a) Cookie banner + promotional modal + native alert() auto-dismissal
      const { page: promoPage, session: promoSession } = await engine.ensureSession('promo-site')
      await promoPage.goto(`${baseUrl}/promo`, { waitUntil: 'domcontentloaded' })
      await new Promise(r => setTimeout(r, 120))
      const dismissed = await dismissObstructions(promoPage, { fastMode: true })
      expect(dismissed.dismissedCount).toBeGreaterThanOrEqual(2)
      expect(promoSession.dismissedDialogs).toBeGreaterThanOrEqual(1)
      const promoVisible = await promoPage.locator('#promo-modal').isVisible()
      const cookieVisible = await promoPage.locator('#cookie-banner').isVisible()
      expect(promoVisible).toBe(false)
      expect(cookieVisible).toBe(false)
      await engine.closeSession('promo-site')

      // (b) X-style 4-step login inside [role="dialog"] with [data-testid="app-bar-close"] preserved
      await vault.upsertSite({
        siteId: 'x',
        label: 'X Mock',
        loginUrl: `${baseUrl}/i/flow/login`,
        username: EXPECTED_USERNAME,
        password: EXPECTED_PASSWORD,
        totpSecret: `otpauth://totp/X?secret=${EXPECTED_TOTP_SECRET}`,
        secondaryIdentifier: EXPECTED_SECONDARY,
      }, profilesDir)

      const loginTool = toolMap.get('browser_vault_blind_login')!
      const loginOut = await loginTool.execute({ siteId: 'x', takeScreenshot: true }, execCtx) as {
        status: string
        currentUrl: string
        dismissedObstructions: number
        screenshotPath?: string
      }

      expect(loginOut.status).toBe('authenticated')
      expect(loginOut.currentUrl).toContain('/home')
      expect(serverState.appBarCloseClicked).toBe(false)
      expect(serverState.cookieAccepted).toBe(true)
      expect(loginOut.screenshotPath).toBeTruthy()
      expect(loginOut.screenshotPath!.startsWith(screenshotsDir)).toBe(true)

      // Zero plaintext secrets or TOTP codes in tool output
      const loginJson = JSON.stringify(loginOut)
      expect(loginJson).not.toContain(EXPECTED_PASSWORD)
      expect(loginJson).not.toContain(EXPECTED_TOTP_SECRET)
      for (const code of validTotpCandidates(EXPECTED_TOTP_SECRET)) {
        expect(loginJson).not.toContain(code)
      }

      // (c) Close browser and relaunch fresh engine against same profilesDir -> persistent cookie retained!
      await engine.closeSession('x')
      const relaunchedEngine = new BrowserEngine({
        headless: true,
        profilesDir,
        screenshotsDir,
        fastMode: true,
        defaultTimeoutMs: 15_000,
      })
      try {
        const relogin = await blindLoginSite(relaunchedEngine, vault, 'x')
        expect(relogin.status).toBe('already_authenticated')
        expect(relogin.currentUrl).toContain('/home')
      } finally {
        await relaunchedEngine.disposeAll()
      }

      // Bonus: SMS verification code handoff -> submitVerificationCodeForSite completes login
      await vault.upsertSite({
        siteId: 'sms-demo',
        label: 'SMS Demo',
        loginUrl: `${baseUrl}/sms-login`,
        username: 'bob@example.com',
      }, profilesDir)
      const smsPause = await blindLoginSite(engine, vault, 'sms-demo')
      expect(smsPause.status).toBe('handoff_required')
      expect(smsPause.reason).toBe('verification_code_required')
      const smsDone = await submitVerificationCodeForSite(engine, vault, 'sms-demo', EXPECTED_SMS_CODE)
      expect(smsDone.status).toBe('authenticated')
      expect(smsDone.currentUrl).toContain('/home')
      expect(JSON.stringify(smsDone)).not.toContain(EXPECTED_SMS_CODE)
      await engine.closeSession('sms-demo')

      // (d) CAPTCHA page triggers handoff_required WITHOUT clicking or bypassing
      await vault.upsertSite({
        siteId: 'captcha-site',
        label: 'Captcha Site',
        loginUrl: `${baseUrl}/captcha-login`,
        username: 'carol@example.com',
        password: 'AnotherSecretPassword',
      }, profilesDir)
      const captchaRes = await blindLoginSite(engine, vault, 'captcha-site')
      expect(captchaRes.status).toBe('handoff_required')
      expect(captchaRes.reason).toBe('captcha_or_antibot')
      expect(serverState.captchaClicked).toBe(false)
      // Context remains open for manual owner handoff
      expect(engine.getActiveSession('captcha-site')).toBeDefined()
      await engine.closeSession('captcha-site')

      // (f) Defense-in-depth: rejected TOTP echoed in DOM error banner is scrubbed from snapshot/result
      await vault.upsertSite({
        siteId: 'totp-echo',
        label: 'TOTP Echo Reject',
        loginUrl: `${baseUrl}/totp-echo-reject`,
        username: 'dave@example.com',
        totpSecret: EXPECTED_TOTP_SECRET,
      }, profilesDir)
      const echoRes = await blindLoginSite(engine, vault, 'totp-echo')
      expect(echoRes.status).toBe('handoff_required')
      expect(echoRes.snapshot?.textExcerpt).toContain('Code [REDACTED] is invalid')
      const echoJson = JSON.stringify(echoRes)
      for (const code of validTotpCandidates(EXPECTED_TOTP_SECRET)) {
        expect(echoJson).not.toContain(code)
      }
      await engine.closeSession('totp-echo')

      // (e) Zero files written inside RAY_HOME and zero secrets in listSites tool
      expect(readdirSync(fakeRayHome)).toEqual([])
      const listOut = await toolMap.get('browser_vault_list_sites')!.execute({}, execCtx)
      const listJson = JSON.stringify(listOut)
      expect(listJson).not.toContain(EXPECTED_PASSWORD)
      expect(listJson).not.toContain(EXPECTED_TOTP_SECRET)
      expect(listJson).not.toContain('AnotherSecretPassword')
    } finally {
      disposeTools()
      await engine.disposeAll()
    }
  }, 60_000)
})
