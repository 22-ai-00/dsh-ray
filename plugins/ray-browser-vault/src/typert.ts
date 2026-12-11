import { z } from 'zod'
import type { TypertContribution } from '@deepseek-ai/dsh-typert-registry'

const codec = <T>(typeSymbol: string, create: () => z.ZodType<T>) => ({
  mode: 'strict' as const,
  typeSymbol,
  create,
})

export const VaultSiteSummarySchema = z.object({
  siteId: z.string().min(1).max(64),
  label: z.string().min(1).max(160),
  loginUrl: z.string().max(2_048),
  maskedUsername: z.string().max(256),
  secondaryIdentifier: z.string().max(256).optional(),
  hasPassword: z.boolean(),
  hasTotp: z.boolean(),
  hasStorageState: z.boolean(),
  hasPersistentProfile: z.boolean(),
  notes: z.string().max(1_024).optional(),
  updatedAt: z.number().int().nonnegative(),
  updatedVia: z.enum(['web-ui', 'lark-card']),
}).readonly()
export type BrowserVaultSiteSummary = Readonly<z.infer<typeof VaultSiteSummarySchema>>

export const ActiveBrowserSessionSchema = z.object({
  siteId: z.string().min(1).max(64),
  url: z.string().max(4_096),
  title: z.string().max(512),
  openSince: z.number().int().nonnegative(),
  dismissedDialogs: z.number().int().nonnegative(),
  pendingHandoff: z.string().max(128).optional(),
}).readonly()
export type BrowserVaultActiveSession = Readonly<z.infer<typeof ActiveBrowserSessionSchema>>

export const BrowserVaultStatusSchema = z.object({
  protocol: z.literal('ray-browser-vault/status/v1'),
  credentialsAvailable: z.boolean(),
  larkChannelAvailable: z.boolean(),
  executableFound: z.boolean(),
  profilesDir: z.string().max(4_096),
  sites: z.array(VaultSiteSummarySchema).max(200).readonly(),
  activeSessions: z.array(ActiveBrowserSessionSchema).max(64).readonly(),
}).readonly()
export type BrowserVaultStatus = Readonly<z.infer<typeof BrowserVaultStatusSchema>>

export const BrowserVaultSiteListSchema = z.array(VaultSiteSummarySchema).max(200).readonly()

export const BrowserVaultSiteWriteResultSchema = z.object({
  ok: z.boolean(),
  site: VaultSiteSummarySchema.optional(),
  message: z.string().max(1_024),
}).readonly()
export type BrowserVaultSiteWriteResult = Readonly<z.infer<typeof BrowserVaultSiteWriteResultSchema>>

export const BrowserVaultDeleteResultSchema = z.object({
  ok: z.boolean(),
  siteId: z.string().max(64),
  message: z.string().max(1_024),
}).readonly()
export type BrowserVaultDeleteResult = Readonly<z.infer<typeof BrowserVaultDeleteResultSchema>>

export const BrowserVaultCloseSessionResultSchema = z.object({
  ok: z.boolean(),
  siteId: z.string().max(64),
  closed: z.boolean(),
  message: z.string().max(1_024),
}).readonly()
export type BrowserVaultCloseSessionResult = Readonly<z.infer<typeof BrowserVaultCloseSessionResultSchema>>

export const BrowserVaultFeishuCardReceiptSchema = z.object({
  sent: z.boolean(),
  operationId: z.string().max(256).optional(),
  messageId: z.string().max(256).optional(),
  chatId: z.string().max(256).optional(),
  expiresAt: z.number().int().nonnegative().optional(),
  reason: z.string().max(1_024).optional(),
}).readonly()
export type BrowserVaultFeishuCardReceipt = Readonly<z.infer<typeof BrowserVaultFeishuCardReceiptSchema>>

export const TYPERT = {
  package: '@dsh-ray/ray-browser-vault',
  face: 'host',
  schemas: [],
  invocations: [
    {
      id: '@dsh-ray/ray-browser-vault#browserVault/status',
      service: 'browserVault',
      namespace: 'browserVault',
      method: 'status',
      invocation: { kind: 'direct' },
      parameters: [],
      result: codec('@dsh-ray/ray-browser-vault#BrowserVaultStatus', () => BrowserVaultStatusSchema),
      sourceLocation: { file: 'plugins/ray-browser-vault/src/typert.ts', line: 100, column: 3 },
    },
    {
      id: '@dsh-ray/ray-browser-vault#browserVault/listSites',
      service: 'browserVault',
      namespace: 'browserVault',
      method: 'listSites',
      invocation: { kind: 'direct' },
      parameters: [],
      result: codec('@dsh-ray/ray-browser-vault#BrowserVaultSiteList', () => BrowserVaultSiteListSchema),
      sourceLocation: { file: 'plugins/ray-browser-vault/src/typert.ts', line: 112, column: 3 },
    },
    {
      id: '@dsh-ray/ray-browser-vault#browserVault/upsertSite',
      service: 'browserVault',
      namespace: 'browserVault',
      method: 'upsertSite',
      invocation: { kind: 'direct' },
      parameters: [
        { name: 'siteId', wire: 'siteId', source: 'json', codec: codec('ray-browser-vault#siteId', () => z.string().min(1).max(64)) },
        { name: 'label', wire: 'label', source: 'json', codec: codec('ray-browser-vault#label', () => z.string().max(160)) },
        { name: 'loginUrl', wire: 'loginUrl', source: 'json', codec: codec('ray-browser-vault#loginUrl', () => z.string().max(2_048)) },
        { name: 'username', wire: 'username', source: 'json', codec: codec('ray-browser-vault#username', () => z.string().min(1).max(320)) },
        { name: 'password', wire: 'password', source: 'json', codec: codec('ray-browser-vault#password', () => z.string().max(2_048)) },
        { name: 'totpSecret', wire: 'totpSecret', source: 'json', codec: codec('ray-browser-vault#totpSecret', () => z.string().max(2_048)) },
        { name: 'clearTotp', wire: 'clearTotp', source: 'json', codec: codec('ray-browser-vault#clearTotp', () => z.boolean()) },
        { name: 'secondaryIdentifier', wire: 'secondaryIdentifier', source: 'json', codec: codec('ray-browser-vault#secondaryIdentifier', () => z.string().max(320)) },
        { name: 'notes', wire: 'notes', source: 'json', codec: codec('ray-browser-vault#notes', () => z.string().max(1_024)) },
      ],
      result: codec('@dsh-ray/ray-browser-vault#BrowserVaultSiteWriteResult', () => BrowserVaultSiteWriteResultSchema),
      sourceLocation: { file: 'plugins/ray-browser-vault/src/typert.ts', line: 124, column: 3 },
    },
    {
      id: '@dsh-ray/ray-browser-vault#browserVault/deleteSite',
      service: 'browserVault',
      namespace: 'browserVault',
      method: 'deleteSite',
      invocation: { kind: 'direct' },
      parameters: [
        { name: 'siteId', wire: 'siteId', source: 'json', codec: codec('ray-browser-vault#deleteSiteId', () => z.string().min(1).max(64)) },
      ],
      result: codec('@dsh-ray/ray-browser-vault#BrowserVaultDeleteResult', () => BrowserVaultDeleteResultSchema),
      sourceLocation: { file: 'plugins/ray-browser-vault/src/typert.ts', line: 145, column: 3 },
    },
    {
      id: '@dsh-ray/ray-browser-vault#browserVault/importStorageState',
      service: 'browserVault',
      namespace: 'browserVault',
      method: 'importStorageState',
      invocation: { kind: 'direct' },
      parameters: [
        { name: 'siteId', wire: 'siteId', source: 'json', codec: codec('ray-browser-vault#importSiteId', () => z.string().min(1).max(64)) },
        { name: 'label', wire: 'label', source: 'json', codec: codec('ray-browser-vault#importLabel', () => z.string().max(160)) },
        { name: 'loginUrl', wire: 'loginUrl', source: 'json', codec: codec('ray-browser-vault#importLoginUrl', () => z.string().max(2_048)) },
        { name: 'username', wire: 'username', source: 'json', codec: codec('ray-browser-vault#importUsername', () => z.string().max(320)) },
        { name: 'storageStateJson', wire: 'storageStateJson', source: 'json', codec: codec('ray-browser-vault#storageStateJson', () => z.string().min(2).max(512_000)) },
      ],
      result: codec('@dsh-ray/ray-browser-vault#BrowserVaultSiteWriteResult', () => BrowserVaultSiteWriteResultSchema),
      sourceLocation: { file: 'plugins/ray-browser-vault/src/typert.ts', line: 158, column: 3 },
    },
    {
      id: '@dsh-ray/ray-browser-vault#browserVault/sendFeishuBlindCard',
      service: 'browserVault',
      namespace: 'browserVault',
      method: 'sendFeishuBlindCard',
      invocation: { kind: 'direct' },
      parameters: [
        { name: 'siteId', wire: 'siteId', source: 'json', codec: codec('ray-browser-vault#feishuSiteId', () => z.string().max(64)) },
        { name: 'label', wire: 'label', source: 'json', codec: codec('ray-browser-vault#feishuLabel', () => z.string().max(160)) },
        { name: 'loginUrl', wire: 'loginUrl', source: 'json', codec: codec('ray-browser-vault#feishuLoginUrl', () => z.string().max(2_048)) },
        { name: 'usernameHint', wire: 'usernameHint', source: 'json', codec: codec('ray-browser-vault#feishuUsernameHint', () => z.string().max(320)) },
        { name: 'secondaryIdentifierHint', wire: 'secondaryIdentifierHint', source: 'json', codec: codec('ray-browser-vault#feishuSecondaryHint', () => z.string().max(320)) },
      ],
      result: codec('@dsh-ray/ray-browser-vault#BrowserVaultFeishuCardReceipt', () => BrowserVaultFeishuCardReceiptSchema),
      sourceLocation: { file: 'plugins/ray-browser-vault/src/typert.ts', line: 176, column: 3 },
    },
    {
      id: '@dsh-ray/ray-browser-vault#browserVault/closeSession',
      service: 'browserVault',
      namespace: 'browserVault',
      method: 'closeSession',
      invocation: { kind: 'direct' },
      parameters: [
        { name: 'siteId', wire: 'siteId', source: 'json', codec: codec('ray-browser-vault#closeSiteId', () => z.string().min(1).max(64)) },
      ],
      result: codec('@dsh-ray/ray-browser-vault#BrowserVaultCloseSessionResult', () => BrowserVaultCloseSessionResultSchema),
      sourceLocation: { file: 'plugins/ray-browser-vault/src/typert.ts', line: 194, column: 3 },
    },
  ],
  model: { services: [], events: [], objects: [] },
} satisfies TypertContribution

/** Bundled into `lib/client.js` for Web UI `ctx.remote.$mount(TYPERT_REMOTE)`. */
export const TYPERT_REMOTE = {
  package: TYPERT.package,
  descriptors: TYPERT.invocations,
}
