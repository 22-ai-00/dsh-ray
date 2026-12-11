import type { Context } from '@deepseek-ai/cordis'
import { defineTool, type ToolRunContext, type ToolsService } from '@deepseek-ai/dsh-tools'
import { blindLoginSite, detectLoginChallenge, submitVerificationCodeForSite } from './blind-login.js'
import {
  captureSnapshot,
  dismissObstructions,
  humanClick,
  humanPause,
  humanScroll,
  humanType,
  type BrowserEngine,
} from './browser-engine.js'
import { dispatchFeishuBlindCard } from './service.js'
import {
  extractSecretsFromPayload,
  normalizeSiteId,
  redactSecretsFromText,
  validateLoginUrl,
  type CredentialVaultStore,
} from './vault.js'

interface AssistantDeliveryOwnerGuardLike {
  ownsSession?(sessionId: string): boolean
  ownsOwnerWorkerSession?(sessionId: string): boolean
  workerTicketsRuntime?(): { ownsOwnerWorkerSession?(sessionId: string): boolean } | undefined
}

function assertOwnerToolSession(ctx: Context, exec: ToolRunContext): string | undefined {
  const sessionId = typeof exec.agent?.session?.id === 'string'
    ? exec.agent.session.id.trim()
    : undefined
  const delivery = ctx.get('assistantDelivery' as never) as AssistantDeliveryOwnerGuardLike | undefined
  if (delivery !== undefined) {
    if (sessionId === undefined || sessionId === '') {
      throw new Error('PERMISSION_DENIED: browser_vault tools require an active owner session.')
    }
    const isOwner = delivery.ownsSession?.(sessionId) === true
      || delivery.ownsOwnerWorkerSession?.(sessionId) === true
      || delivery.workerTicketsRuntime?.()?.ownsOwnerWorkerSession?.(sessionId) === true
    if (!isOwner) {
      throw new Error('PERMISSION_DENIED: browser_vault tools are restricted to owner sessions.')
    }
  }
  return sessionId
}

function renderJsonText(value: unknown): [{ type: 'text'; text: string }] {
  return [{ type: 'text', text: JSON.stringify(value, null, 2) }]
}

/**
 * Register the 6 double-blind Browser Vault Agent tools onto `tools`.
 * Every tool enforces Owner-session defense-in-depth when `assistantDelivery` is present
 * and guarantees zero plaintext secret leakage in return values or errors.
 */
export function registerBrowserVaultTools(
  ctx: Context,
  tools: ToolsService,
  vault: CredentialVaultStore,
  engine: BrowserEngine,
): () => void {
  const listSitesTool = defineTool({
    name: 'browser_vault_list_sites',
    description: 'List configured browser vault sites (redacted metadata only; passwords, TOTP secrets, and cookies are never returned) and active Playwright browser sessions.',
    parameters: {},
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          credentialsAvailable: { type: 'boolean', required: true },
          sites: {
            type: 'array',
            required: true,
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                siteId: { type: 'string', required: true },
                label: { type: 'string', required: true },
                loginUrl: { type: 'string', required: true },
                maskedUsername: { type: 'string', required: true },
                secondaryIdentifier: { type: 'string' },
                hasPassword: { type: 'boolean', required: true },
                hasTotp: { type: 'boolean', required: true },
                hasStorageState: { type: 'boolean', required: true },
                hasPersistentProfile: { type: 'boolean', required: true },
                notes: { type: 'string' },
                updatedAt: { type: 'integer', required: true },
                updatedVia: { type: 'string', enum: ['web-ui', 'lark-card'], required: true },
              },
            },
          },
          activeSessions: {
            type: 'array',
            required: true,
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                siteId: { type: 'string', required: true },
                url: { type: 'string', required: true },
                openSince: { type: 'integer', required: true },
                dismissedDialogs: { type: 'integer', required: true },
                pendingHandoff: { type: 'string' },
              },
            },
          },
        },
      },
      render: (_args, value) => renderJsonText(value),
    },
    isConcurrencySafe: () => true,
    execute: async (_args, exec) => {
      assertOwnerToolSession(ctx, exec)
      const sites = await vault.listSites(engine.getConfig().profilesDir)
      const activeSessions = engine.listActiveSessions().map(session => ({
        siteId: session.siteId,
        url: session.url,
        openSince: session.openSince,
        dismissedDialogs: session.dismissedDialogs,
        ...(session.pendingHandoff !== undefined ? { pendingHandoff: session.pendingHandoff } : {}),
      }))
      return {
        credentialsAvailable: vault.isAvailable(),
        sites: sites.map(site => ({
          siteId: site.siteId,
          label: site.label,
          loginUrl: site.loginUrl,
          maskedUsername: site.maskedUsername,
          ...(site.secondaryIdentifier !== undefined ? { secondaryIdentifier: site.secondaryIdentifier } : {}),
          hasPassword: site.hasPassword,
          hasTotp: site.hasTotp,
          hasStorageState: site.hasStorageState,
          hasPersistentProfile: site.hasPersistentProfile,
          ...(site.notes !== undefined ? { notes: site.notes } : {}),
          updatedAt: site.updatedAt,
          updatedVia: site.updatedVia,
        })),
        activeSessions,
      }
    },
  })

  const requestCredentialsTool = defineTool({
    name: 'browser_vault_request_credentials',
    description: 'Send an Owner-only Feishu DM double-blind credential card (never asking the owner to type passwords in chat) or return local Web UI instructions if Feishu is unavailable.',
    parameters: {
      siteId: { type: 'string', description: 'Target site identifier, e.g. "x", "github", or custom kebab-case id.' },
      label: { type: 'string', description: 'Optional human-friendly site label.' },
      loginUrl: { type: 'string', description: 'Optional login URL override.' },
      usernameHint: { type: 'string', description: 'Optional pre-filled username hint (never a password).' },
      secondaryIdentifierHint: { type: 'string', description: 'Optional @handle or phone hint for X unusual-login verification.' },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          sent: { type: 'boolean', required: true },
          channel: { type: 'string', enum: ['feishu-dm', 'web-ui-fallback'], required: true },
          operationId: { type: 'string' },
          messageId: { type: 'string' },
          chatId: { type: 'string' },
          expiresAt: { type: 'integer' },
          reason: { type: 'string' },
          guidance: { type: 'string', required: true },
        },
      },
      render: (_args, value) => renderJsonText(value),
    },
    execute: async (args, exec) => {
      const callerSessionId = assertOwnerToolSession(ctx, exec)
      const receipt = await dispatchFeishuBlindCard(ctx, {
        ...(args.siteId !== undefined ? { siteId: args.siteId } : {}),
        ...(args.label !== undefined ? { label: args.label } : {}),
        ...(args.loginUrl !== undefined ? { loginUrl: args.loginUrl } : {}),
        ...(args.usernameHint !== undefined ? { usernameHint: args.usernameHint } : {}),
        ...(args.secondaryIdentifierHint !== undefined ? { secondaryIdentifierHint: args.secondaryIdentifierHint } : {}),
        ...(callerSessionId !== undefined ? { callerSessionId } : {}),
      })
      if (receipt.sent) {
        return {
          sent: true,
          channel: 'feishu-dm' as const,
          ...(receipt.operationId !== undefined ? { operationId: receipt.operationId } : {}),
          ...(receipt.messageId !== undefined ? { messageId: receipt.messageId } : {}),
          ...(receipt.chatId !== undefined ? { chatId: receipt.chatId } : {}),
          ...(receipt.expiresAt !== undefined ? { expiresAt: receipt.expiresAt } : {}),
          guidance: 'Sent a private double-blind credential card to the owner on Feishu DM. Wait for the owner to submit it, then call browser_vault_blind_login.',
        }
      }
      return {
        sent: false,
        channel: 'web-ui-fallback' as const,
        ...(receipt.reason !== undefined ? { reason: receipt.reason } : {}),
        guidance: 'Feishu blind card could not be sent. Ask the owner to open the local DSH Web UI -> "Browser Vault" (浏览器凭据库) panel to save credentials securely without pasting passwords into chat.',
      }
    },
  })

  const blindLoginTool = defineTool({
    name: 'browser_vault_blind_login',
    description: 'Open the site persistent Playwright profile and perform a multi-step double-blind login using Host ctx.credentials (username, secondary handle, password, and RFC 6238 TOTP computed inside Host memory). Pauses with handoff_required on CAPTCHA or SMS/email verification without bypassing.',
    parameters: {
      siteId: { type: 'string', required: true, description: 'Site identifier (e.g. "x", "github").' },
      takeScreenshot: { type: 'boolean', description: 'Capture a screenshot under /tmp/ray-browser-vault-shots on completion or handoff.' },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          status: {
            type: 'string',
            enum: ['authenticated', 'already_authenticated', 'handoff_required', 'missing_credentials', 'failed'],
            required: true,
          },
          siteId: { type: 'string', required: true },
          reason: { type: 'string' },
          currentUrl: { type: 'string', required: true },
          message: { type: 'string', required: true },
          dismissedObstructions: { type: 'integer', required: true },
          dismissedDialogs: { type: 'integer', required: true },
          screenshotPath: { type: 'string' },
          title: { type: 'string' },
          textExcerpt: { type: 'string' },
        },
      },
      render: (_args, value) => renderJsonText(value),
    },
    timeoutMs: 90_000,
    execute: async (args, exec) => {
      assertOwnerToolSession(ctx, exec)
      const result = await blindLoginSite(
        engine,
        vault,
        args.siteId,
        args.takeScreenshot !== undefined ? { takeScreenshot: args.takeScreenshot } : {},
      )
      return {
        status: result.status,
        siteId: result.siteId,
        ...(result.reason !== undefined ? { reason: result.reason } : {}),
        currentUrl: result.currentUrl,
        message: result.message,
        dismissedObstructions: result.dismissedObstructions,
        dismissedDialogs: result.dismissedDialogs,
        ...(result.screenshotPath !== undefined ? { screenshotPath: result.screenshotPath } : {}),
        ...(result.snapshot !== undefined ? { title: result.snapshot.title, textExcerpt: result.snapshot.textExcerpt } : {}),
      }
    },
  })

  const submitVerificationCodeTool = defineTool({
    name: 'browser_vault_submit_verification_code',
    description: 'Complete a paused login handoff by submitting an owner-provided SMS/email verification code or secondary @handle/phone into the open browser session.',
    parameters: {
      siteId: { type: 'string', required: true, description: 'Site identifier with a paused login session.' },
      code: { type: 'string', required: true, description: 'Verification code or secondary identifier provided by the owner.' },
      takeScreenshot: { type: 'boolean', description: 'Capture a screenshot after submission.' },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          status: {
            type: 'string',
            enum: ['authenticated', 'already_authenticated', 'handoff_required', 'missing_credentials', 'failed'],
            required: true,
          },
          siteId: { type: 'string', required: true },
          reason: { type: 'string' },
          currentUrl: { type: 'string', required: true },
          message: { type: 'string', required: true },
          dismissedObstructions: { type: 'integer', required: true },
          dismissedDialogs: { type: 'integer', required: true },
          screenshotPath: { type: 'string' },
          title: { type: 'string' },
          textExcerpt: { type: 'string' },
        },
      },
      render: (_args, value) => renderJsonText(value),
    },
    timeoutMs: 60_000,
    execute: async (args, exec) => {
      assertOwnerToolSession(ctx, exec)
      const result = await submitVerificationCodeForSite(
        engine,
        vault,
        args.siteId,
        args.code,
        args.takeScreenshot !== undefined ? { takeScreenshot: args.takeScreenshot } : {},
      )
      return {
        status: result.status,
        siteId: result.siteId,
        ...(result.reason !== undefined ? { reason: result.reason } : {}),
        currentUrl: result.currentUrl,
        message: result.message,
        dismissedObstructions: result.dismissedObstructions,
        dismissedDialogs: result.dismissedDialogs,
        ...(result.screenshotPath !== undefined ? { screenshotPath: result.screenshotPath } : {}),
        ...(result.snapshot !== undefined ? { title: result.snapshot.title, textExcerpt: result.snapshot.textExcerpt } : {}),
      }
    },
  })

  const navigateTool = defineTool({
    name: 'browser_vault_navigate',
    description: 'Navigate a site persistent Playwright browser session to a URL, auto-dismissing safe cookie banners and non-auth overlays, and returning a sanitized page snapshot.',
    parameters: {
      siteId: { type: 'string', required: true, description: 'Site identifier whose persistent browser profile to use.' },
      url: { type: 'string', required: true, description: 'Target http(s) URL to navigate to.' },
      dismissPopups: { type: 'boolean', description: 'Whether to auto-dismiss safe cookie/promo popups (default true).' },
      takeScreenshot: { type: 'boolean', description: 'Capture a screenshot under /tmp/ray-browser-vault-shots.' },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          siteId: { type: 'string', required: true },
          url: { type: 'string', required: true },
          title: { type: 'string', required: true },
          textExcerpt: { type: 'string', required: true },
          interactiveHints: { type: 'array', items: { type: 'string' }, required: true },
          dismissedObstructions: { type: 'integer', required: true },
          dismissedDialogs: { type: 'integer', required: true },
          challengeDetected: { type: 'string' },
          screenshotPath: { type: 'string' },
        },
      },
      render: (_args, value) => renderJsonText(value),
    },
    timeoutMs: 60_000,
    execute: async (args, exec) => {
      assertOwnerToolSession(ctx, exec)
      const siteId = normalizeSiteId(args.siteId)
      const targetUrl = validateLoginUrl(args.url)
      const record = await vault.readSecretRecordForHostUse(siteId)
      const secrets = extractSecretsFromPayload(record)
      const { page, session } = await engine.ensureSession(
        siteId,
        record?.storageStateJson !== undefined ? { storageStateJson: record.storageStateJson } : {},
      )
      try {
        await page.goto(targetUrl, { waitUntil: 'domcontentloaded' })
        await humanPause(150, 320, engine.getConfig().fastMode)
        let dismissedObstructions = 0
        if (args.dismissPopups !== false) {
          const dismissed = await dismissObstructions(page, { fastMode: engine.getConfig().fastMode })
          dismissedObstructions = dismissed.dismissedCount
        }
        const challenge = await detectLoginChallenge(page)
        const snapshot = await captureSnapshot(page, siteId, {
          dismissedDialogs: session.dismissedDialogs,
          screenshotsDir: engine.getScreenshotsDir(),
          takeScreenshot: args.takeScreenshot === true,
          redactSecrets: secrets,
        })
        return {
          siteId,
          url: snapshot.url,
          title: snapshot.title,
          textExcerpt: snapshot.textExcerpt,
          interactiveHints: [...snapshot.interactiveHints],
          dismissedObstructions,
          dismissedDialogs: session.dismissedDialogs,
          ...(challenge !== undefined ? { challengeDetected: `${challenge.reason}: ${challenge.detail}` } : {}),
          ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
        }
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error)
        throw new Error(redactSecretsFromText(msg, secrets))
      }
    },
  })

  const actTool = defineTool({
    name: 'browser_vault_act',
    description: 'Perform a humanoid browser action in an active site persistent Playwright session: click, type, scroll, wait, dismiss_popups, screenshot, extract_text, or close_session.',
    parameters: {
      siteId: { type: 'string', required: true, description: 'Site identifier.' },
      action: {
        type: 'string',
        required: true,
        enum: ['click', 'type', 'scroll', 'wait', 'dismiss_popups', 'screenshot', 'extract_text', 'close_session'],
        description: 'Action to execute.',
      },
      selector: { type: 'string', description: 'CSS/Playwright selector for click, type, or extract_text.' },
      text: { type: 'string', description: 'Text to type for action="type".' },
      pressEnter: { type: 'boolean', description: 'Press Enter after typing (for action="type").' },
      deltaY: { type: 'integer', description: 'Vertical scroll delta in pixels (for action="scroll", default 600).' },
      waitMs: { type: 'integer', description: 'Wait duration in milliseconds (for action="wait", 100..15000).' },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          ok: { type: 'boolean', required: true },
          siteId: { type: 'string', required: true },
          action: { type: 'string', required: true },
          url: { type: 'string' },
          title: { type: 'string' },
          textExcerpt: { type: 'string' },
          dismissedObstructions: { type: 'integer' },
          dismissedDialogs: { type: 'integer' },
          screenshotPath: { type: 'string' },
          message: { type: 'string', required: true },
        },
      },
      render: (_args, value) => renderJsonText(value),
    },
    timeoutMs: 60_000,
    execute: async (args, exec) => {
      assertOwnerToolSession(ctx, exec)
      const siteId = normalizeSiteId(args.siteId)
      if (args.action === 'close_session') {
        const closed = await engine.closeSession(siteId)
        return {
          ok: true,
          siteId,
          action: args.action,
          message: closed ? `Closed browser session for "${siteId}".` : `No open session for "${siteId}".`,
        }
      }

      const record = await vault.readSecretRecordForHostUse(siteId)
      const secrets = extractSecretsFromPayload(record)
      const { page, session } = await engine.ensureSession(
        siteId,
        record?.storageStateJson !== undefined ? { storageStateJson: record.storageStateJson } : {},
      )
      const fastMode = engine.getConfig().fastMode

      try {
        let dismissedObstructions = 0
        let extractedText: string | undefined
        let takeScreenshot = false

        if (args.action === 'click') {
          if (args.selector === undefined || args.selector.trim() === '') {
            throw new Error('action="click" requires a non-empty selector.')
          }
          await humanClick(page.locator(args.selector).first(), { fastMode })
        } else if (args.action === 'type') {
          if (args.selector === undefined || args.selector.trim() === '') {
            throw new Error('action="type" requires a non-empty selector.')
          }
          if (args.text === undefined) {
            throw new Error('action="type" requires text.')
          }
          const locator = page.locator(args.selector).first()
          await humanType(locator, args.text, { fastMode })
          if (args.pressEnter === true) {
            await locator.press('Enter')
            await humanPause(120, 260, fastMode)
          }
        } else if (args.action === 'scroll') {
          await humanScroll(page, args.deltaY ?? 600, { fastMode })
        } else if (args.action === 'wait') {
          const clamped = Math.max(100, Math.min(15_000, args.waitMs ?? 1_000))
          await new Promise(resolveTimer => setTimeout(resolveTimer, clamped))
        } else if (args.action === 'dismiss_popups') {
          const dismissed = await dismissObstructions(page, { fastMode })
          dismissedObstructions = dismissed.dismissedCount
        } else if (args.action === 'screenshot') {
          takeScreenshot = true
        } else if (args.action === 'extract_text') {
          if (args.selector !== undefined && args.selector.trim() !== '') {
            const raw = await page.locator(args.selector).first().innerText().catch(() => '')
            extractedText = redactSecretsFromText(raw.slice(0, 6_000), secrets)
          }
        }

        const snapshot = await captureSnapshot(page, siteId, {
          dismissedDialogs: session.dismissedDialogs,
          screenshotsDir: engine.getScreenshotsDir(),
          takeScreenshot,
          redactSecrets: secrets,
        })
        return {
          ok: true,
          siteId,
          action: args.action,
          url: snapshot.url,
          title: snapshot.title,
          textExcerpt: extractedText ?? snapshot.textExcerpt,
          dismissedObstructions,
          dismissedDialogs: session.dismissedDialogs,
          ...(snapshot.screenshotPath !== undefined ? { screenshotPath: snapshot.screenshotPath } : {}),
          message: `Completed "${args.action}" on "${siteId}".`,
        }
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error)
        throw new Error(redactSecretsFromText(msg, secrets))
      }
    },
  })

  const disposers = [
    tools.register(listSitesTool),
    tools.register(requestCredentialsTool),
    tools.register(blindLoginTool),
    tools.register(submitVerificationCodeTool),
    tools.register(navigateTool),
    tools.register(actTool),
  ]

  return () => {
    for (const dispose of [...disposers].reverse()) {
      try { dispose() } catch { /* ignore */ }
    }
  }
}
