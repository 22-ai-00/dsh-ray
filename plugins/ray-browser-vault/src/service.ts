import type { Context } from '@deepseek-ai/cordis'
import { principalOf, RemoteError, TypertRemoteService } from '@deepseek-ai/dsh-typert-protocol'
import type { BrowserEngine } from './browser-engine.js'
import type {
  BrowserVaultCloseSessionResult,
  BrowserVaultDeleteResult,
  BrowserVaultFeishuCardReceipt,
  BrowserVaultSiteSummary,
  BrowserVaultSiteWriteResult,
  BrowserVaultStatus,
} from './typert.js'
import {
  CREDENTIAL_SCOPE,
  getSitePreset,
  normalizeSiteId,
  redactSecretsFromText,
  type CredentialVaultStore,
} from './vault.js'

declare module '@deepseek-ai/dsh-typert-protocol' {
  interface RemoteErrorDetailsMap {
    'PERMISSION_DENIED': { readonly reason?: string }
  }
}

export interface LarkBlindCredentialCardRequestLike {
  readonly siteId?: string
  readonly label?: string
  readonly loginUrl?: string
  readonly usernameHint?: string
  readonly secondaryIdentifierHint?: string
  readonly credentialScope?: string
  readonly callerSessionId?: string
  readonly ttlMs?: number
}

export interface LarkBlindCredentialCardReceiptLike {
  readonly sent: boolean
  readonly operationId?: string
  readonly messageId?: string
  readonly chatId?: string
  readonly expiresAt?: number
  readonly reason?: string
}

export interface LarkChannelBlindCardBridge {
  sendBlindCredentialCard?(
    request?: LarkBlindCredentialCardRequestLike,
  ): Promise<LarkBlindCredentialCardReceiptLike>
}

export async function dispatchFeishuBlindCard(
  ctx: Context,
  request: {
    readonly siteId?: string
    readonly label?: string
    readonly loginUrl?: string
    readonly usernameHint?: string
    readonly secondaryIdentifierHint?: string
    readonly callerSessionId?: string
  },
): Promise<BrowserVaultFeishuCardReceipt> {
  const larkChannel = ctx.get('larkChannel' as never) as LarkChannelBlindCardBridge | undefined
  if (larkChannel === undefined || typeof larkChannel.sendBlindCredentialCard !== 'function') {
    return {
      sent: false,
      reason: 'Feishu channel (@dsh-ray/lark-channel) is unavailable or not connected; please fill credentials directly in the local Browser Vault Web UI.',
    }
  }
  let normalizedSiteId: string | undefined
  if (request.siteId !== undefined && request.siteId.trim() !== '') {
    normalizedSiteId = normalizeSiteId(request.siteId)
  }
  const preset = normalizedSiteId !== undefined ? getSitePreset(normalizedSiteId) : undefined
  const label = request.label !== undefined && request.label.trim() !== ''
    ? request.label.trim()
    : preset?.label
  const loginUrl = request.loginUrl !== undefined && request.loginUrl.trim() !== ''
    ? request.loginUrl.trim()
    : preset?.loginUrl
  try {
    const receipt = await larkChannel.sendBlindCredentialCard({
      ...(normalizedSiteId !== undefined ? { siteId: normalizedSiteId } : {}),
      ...(label !== undefined ? { label } : {}),
      ...(loginUrl !== undefined ? { loginUrl } : {}),
      ...(request.usernameHint !== undefined && request.usernameHint.trim() !== '' ? { usernameHint: request.usernameHint.trim() } : {}),
      ...(request.secondaryIdentifierHint !== undefined && request.secondaryIdentifierHint.trim() !== ''
        ? { secondaryIdentifierHint: request.secondaryIdentifierHint.trim() }
        : {}),
      credentialScope: CREDENTIAL_SCOPE,
      ...(request.callerSessionId !== undefined && request.callerSessionId.trim() !== ''
        ? { callerSessionId: request.callerSessionId.trim() }
        : {}),
    })
    return {
      sent: receipt.sent === true,
      ...(typeof receipt.operationId === 'string' ? { operationId: receipt.operationId } : {}),
      ...(typeof receipt.messageId === 'string' ? { messageId: receipt.messageId } : {}),
      ...(typeof receipt.chatId === 'string' ? { chatId: receipt.chatId } : {}),
      ...(typeof receipt.expiresAt === 'number' && Number.isFinite(receipt.expiresAt) ? { expiresAt: Math.trunc(receipt.expiresAt) } : {}),
      ...(typeof receipt.reason === 'string' ? { reason: receipt.reason } : {}),
    }
  } catch (error) {
    return {
      sent: false,
      reason: error instanceof Error ? error.message : String(error),
    }
  }
}

/**
 * Host Typert Remote Service (`browserVault`) serving the local Web Management UI.
 *
 * Security invariants:
 * - Read RPCs (`status`, `listSites`) return ONLY redacted metadata, never `password`,
 *   `totpSecret`, or `storageStateJson`.
 * - Every mutating RPC enforces `this.ctx.invocation !== undefined && principalOf(this.ctx.invocation) === undefined`,
 *   rejecting non-owner principals and unauthenticated calls with `RemoteError('PERMISSION_DENIED', ...)`.
 */
export class BrowserVaultService extends TypertRemoteService {
  constructor(
    ctx: Context,
    private readonly vault: CredentialVaultStore,
    private readonly engine: BrowserEngine,
  ) {
    super(ctx, 'browserVault')
  }

  private assertOwnerInvocation(): void {
    if (this.ctx.invocation === undefined || principalOf(this.ctx.invocation) !== undefined) {
      throw new RemoteError(
        'PERMISSION_DENIED',
        'Browser Vault mutating RPCs require an authenticated local owner invocation.',
        { reason: 'owner-invocation-required' },
      )
    }
  }

  async status(): Promise<BrowserVaultStatus> {
    const profilesDir = this.engine.getConfig().profilesDir
    const sites = await this.vault.listSites(profilesDir)
    const activeSessions = this.engine.listActiveSessions()
    const larkChannel = this.ctx.get('larkChannel' as never) as LarkChannelBlindCardBridge | undefined
    return {
      protocol: 'ray-browser-vault/status/v1',
      credentialsAvailable: this.vault.isAvailable(),
      larkChannelAvailable: typeof larkChannel?.sendBlindCredentialCard === 'function',
      executableFound: this.engine.resolveExecutablePath() !== undefined,
      profilesDir,
      sites,
      activeSessions,
    }
  }

  async listSites(): Promise<readonly BrowserVaultSiteSummary[]> {
    return await this.vault.listSites(this.engine.getConfig().profilesDir)
  }

  async upsertSite(
    siteId: string,
    label: string,
    loginUrl: string,
    username: string,
    password: string,
    totpSecret: string,
    clearTotp: boolean,
    secondaryIdentifier: string,
    notes: string,
  ): Promise<BrowserVaultSiteWriteResult> {
    this.assertOwnerInvocation()
    try {
      const site = await this.vault.upsertSite(
        {
          siteId,
          label,
          loginUrl,
          username,
          ...(password !== '' ? { password } : {}),
          ...(totpSecret !== '' ? { totpSecret } : {}),
          clearTotp,
          secondaryIdentifier,
          notes,
          updatedVia: 'web-ui',
        },
        this.engine.getConfig().profilesDir,
      )
      return {
        ok: true,
        site,
        message: `Saved credentials for "${site.siteId}" into Host ctx.credentials.`,
      }
    } catch (error) {
      const raw = error instanceof Error ? error.message : String(error)
      return {
        ok: false,
        message: redactSecretsFromText(raw, [password, totpSecret]),
      }
    }
  }

  async deleteSite(siteId: string): Promise<BrowserVaultDeleteResult> {
    this.assertOwnerInvocation()
    try {
      const normalized = await this.vault.deleteSite(siteId)
      await this.engine.closeSession(normalized).catch(() => {})
      return {
        ok: true,
        siteId: normalized,
        message: `Deleted credentials for "${normalized}".`,
      }
    } catch (error) {
      return {
        ok: false,
        siteId,
        message: error instanceof Error ? error.message : String(error),
      }
    }
  }

  async importStorageState(
    siteId: string,
    label: string,
    loginUrl: string,
    username: string,
    storageStateJson: string,
  ): Promise<BrowserVaultSiteWriteResult> {
    this.assertOwnerInvocation()
    try {
      const site = await this.vault.importStorageState(
        {
          siteId,
          label,
          loginUrl,
          username,
          storageStateJson,
          updatedVia: 'web-ui',
        },
        this.engine.getConfig().profilesDir,
      )
      return {
        ok: true,
        site,
        message: `Imported cookies/storageState for "${site.siteId}".`,
      }
    } catch (error) {
      const raw = error instanceof Error ? error.message : String(error)
      return {
        ok: false,
        message: redactSecretsFromText(raw, [storageStateJson]),
      }
    }
  }

  async sendFeishuBlindCard(
    siteId: string,
    label: string,
    loginUrl: string,
    usernameHint: string,
    secondaryIdentifierHint: string,
  ): Promise<BrowserVaultFeishuCardReceipt> {
    this.assertOwnerInvocation()
    return await dispatchFeishuBlindCard(this.ctx, {
      siteId,
      label,
      loginUrl,
      usernameHint,
      secondaryIdentifierHint,
    })
  }

  async closeSession(siteId: string): Promise<BrowserVaultCloseSessionResult> {
    this.assertOwnerInvocation()
    try {
      const normalized = normalizeSiteId(siteId)
      const closed = await this.engine.closeSession(normalized)
      return {
        ok: true,
        siteId: normalized,
        closed,
        message: closed
          ? `Closed browser session for "${normalized}".`
          : `No open browser session for "${normalized}".`,
      }
    } catch (error) {
      return {
        ok: false,
        siteId,
        closed: false,
        message: error instanceof Error ? error.message : String(error),
      }
    }
  }
}
