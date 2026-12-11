import type { Context } from '@deepseek-ai/cordis'
import Schema from '@deepseek-ai/schemastery'
import { BrowserEngine, resolveDefaultProfilesDir } from './browser-engine.js'
import { BrowserVaultService } from './service.js'
import { registerBrowserVaultTools } from './tools.js'
import { TYPERT } from './typert.js'
import { CredentialVaultStore } from './vault.js'
import { version } from './version.js'

export const name = 'dsh-ray-ray-browser-vault'
export { version }

export interface RayBrowserVaultConfig {
  readonly headless: boolean
  readonly executablePath: string
  readonly profilesDir: string
  readonly screenshotsDir: string
  readonly defaultTimeoutMs: number
  readonly fastMode: boolean
}

const configSchema = Schema.object({
  headless: Schema.boolean().default(true)
    .description('Run Playwright Chromium in headless mode (default true).'),
  executablePath: Schema.string().default('')
    .description('Optional explicit Chromium/Chrome executable path; auto-discovers Playwright cache or system Chromium when blank.'),
  profilesDir: Schema.string().default('')
    .description('Optional persistent browser profiles root directory; defaults to <DSH_HOME>/assistant-workspace/.browser-profiles and must never reside under RAY_HOME (~/.ray).'),
  screenshotsDir: Schema.string().default('/tmp/ray-browser-vault-shots')
    .description('Temporary directory for optional screenshots; must never reside under RAY_HOME (~/.ray).'),
  defaultTimeoutMs: Schema.number().default(20_000)
    .description('Default Playwright action timeout in milliseconds.'),
  fastMode: Schema.boolean().default(false)
    .description('Reduce humanoid typing/pause delays (intended for automated tests).'),
})

export const Config = configSchema as unknown as Schema<RayBrowserVaultConfig>

export {
  decodeBase32,
  generateTotpCode,
  normalizeTotpSecretInput,
  parseTotpSecretInput,
  type GenerateTotpOptions,
  type ParsedTotpSecret,
  type TotpAlgorithm,
} from './totp.js'
export {
  CREDENTIAL_SCOPE,
  SITE_ID_PATTERN,
  SITE_PRESETS,
  CredentialVaultStore,
  assertOutsideRayHome,
  extractSecretsFromPayload,
  getSitePreset,
  maskUsername,
  normalizeSiteId,
  parseStorageStateJson,
  parseVaultGrantPayload,
  redactSecretsFromText,
  resolveRayHome,
  toVaultSiteSummary,
  validateLoginUrl,
  type ImportStorageStateInput,
  type NormalizedStorageState,
  type PlaywrightCookieLike,
  type SitePreset,
  type UpsertVaultSiteInput,
  type VaultGrantPayload,
  type VaultSiteSummary,
  type VaultUpdateSource,
} from './vault.js'
export {
  BrowserEngine,
  captureSnapshot,
  discoverChromiumExecutable,
  dismissObstructions,
  humanClick,
  humanPause,
  humanScroll,
  humanType,
  resolveDefaultProfilesDir,
  resolvePlaywrightBrowsersPath,
  type ActiveSessionInfo,
  type BrowserEngineConfig,
  type DismissObstructionsResult,
  type PageSnapshot,
} from './browser-engine.js'
export {
  blindLoginSite,
  detectLoginChallenge,
  submitVerificationCodeForSite,
  type BlindLoginOptions,
  type BlindLoginResult,
  type BlindLoginStatus,
  type HandoffReason,
} from './blind-login.js'
export {
  BrowserVaultService,
  dispatchFeishuBlindCard,
  type LarkBlindCredentialCardReceiptLike,
  type LarkBlindCredentialCardRequestLike,
  type LarkChannelBlindCardBridge,
} from './service.js'
export { registerBrowserVaultTools } from './tools.js'
export {
  ActiveBrowserSessionSchema,
  BrowserVaultCloseSessionResultSchema,
  BrowserVaultDeleteResultSchema,
  BrowserVaultFeishuCardReceiptSchema,
  BrowserVaultSiteListSchema,
  BrowserVaultSiteWriteResultSchema,
  BrowserVaultStatusSchema,
  TYPERT,
  TYPERT_REMOTE,
  VaultSiteSummarySchema,
  type BrowserVaultActiveSession,
  type BrowserVaultCloseSessionResult,
  type BrowserVaultDeleteResult,
  type BrowserVaultFeishuCardReceipt,
  type BrowserVaultSiteSummary,
  type BrowserVaultSiteWriteResult,
  type BrowserVaultStatus,
} from './typert.js'

export function apply(ctx: Context, rawConfig?: Partial<RayBrowserVaultConfig>): void {
  const validated = Config((rawConfig ?? {}) as RayBrowserVaultConfig)
  const resolvedProfilesDir = validated.profilesDir.trim() !== ''
    ? validated.profilesDir.trim()
    : resolveDefaultProfilesDir()

  const vault = new CredentialVaultStore(ctx)
  const engine = new BrowserEngine({
    headless: validated.headless,
    executablePath: validated.executablePath,
    profilesDir: resolvedProfilesDir,
    screenshotsDir: validated.screenshotsDir,
    defaultTimeoutMs: validated.defaultTimeoutMs,
    fastMode: validated.fastMode,
  })

  if (typeof ctx.effect === 'function') {
    ctx.effect(() => () => engine.disposeAll())
  }

  if (typeof ctx.inject === 'function') {
    ctx.inject(['typert'], (typertCtx) => {
      new BrowserVaultService(typertCtx, vault, engine)
      const disposeTypert = typertCtx.typert.register(TYPERT)
      return async () => {
        await disposeTypert()
      }
    })

    ctx.inject(['tools'], (toolsCtx) => {
      return registerBrowserVaultTools(toolsCtx, toolsCtx.tools, vault, engine)
    })
  }

  ctx.logger?.info?.(`Ray Browser Vault plugin loaded (v${version})`)
}
