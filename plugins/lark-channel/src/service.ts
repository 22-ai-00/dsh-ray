import { createHash, randomBytes, randomUUID } from 'node:crypto'
import { lstat, open, readFile, realpath, rename, rm } from 'node:fs/promises'
import { basename, dirname, isAbsolute, join, resolve } from 'node:path'
import { Context, Service } from '@deepseek-ai/cordis'
import {
  type AssistantDeliveryService,
  DeliveryAdapterRegistryStoppedError,
  type LarkSlashCommandDescriptor,
  type OwnerSelfIterationControlRequest,
  type OwnerSelfIterationControlResult,
} from '@dsh-ray/assistant-delivery'
import { isMap, isScalar, isSeq, parseDocument, type YAMLMap } from 'yaml'
import {
  LarkDeliveryAdapter,
  type LarkBlindCredentialSettlementInput,
  type LarkBlindCredentialSettlementResult,
} from './adapter.js'
import { loadCliAutoUpdateModule, type CliAutoUpdateModule } from './auto-update-bridge.js'
import { tryBuildLarkCommandCard } from './command-card.js'
import { Config, extractLarkUxConfig, type LarkUxConfig } from './config.js'
import {
  buildCredentialVaultKey,
  DEFAULT_CREDENTIAL_VAULT_SCOPE,
  defaultVaultSitePreset,
  isValidCredentialVaultScope,
  maskAccountIdentifier,
  normalizeVaultSiteId,
} from './credential-vault-card.js'
import {
  createOfficialLarkTransport,
  LARK_APPROVAL_CARD_MAX_BYTES,
  renderLarkMessage,
  type OfficialLarkTransportOptions,
} from './sdk.js'
import { withDshHomeLifecycleLock } from './setup.js'
import {
  getCanonicalLarkSlashCommandSpecs,
  reconcileLarkSlashCommands,
  toLarkSlashCommandSpecs,
} from './slash-commands.js'
import { LarkTransportError, type LarkChannelHealth, type LarkSendInput, type LarkTransport } from './types.js'

const SELF_ITERATION_TOGGLE_SPECS = [
  { rowId: 'dsh-ray-assistant-work-items', pkgName: '@dsh-ray/assistant-work-items' },
  { rowId: 'dsh-ray-assistant-proactive', pkgName: '@dsh-ray/assistant-proactive' },
  { rowId: 'dsh-ray-assistant-growth-driver', pkgName: '@dsh-ray/assistant-growth-driver' },
  { rowId: 'dsh-ray-assistant-dreaming', pkgName: '@dsh-ray/assistant-dreaming' },
  { rowId: 'dsh-ray-assistant-memory-learning', pkgName: '@dsh-ray/assistant-memory-learning' },
  { rowId: 'dsh-ray-assistant-association', pkgName: '@dsh-ray/assistant-association' },
  { rowId: 'dsh-ray-assistant-evaluation', pkgName: '@dsh-ray/assistant-evaluation' },
  { rowId: 'dsh-ray-assistant-evolution', pkgName: '@dsh-ray/assistant-evolution' },
  { rowId: 'dsh-ray-preference-learning', pkgName: '@dsh-ray/preference-learning' },
] as const

const SELF_ITERATION_TOGGLE_BY_ID = new Map<string, (typeof SELF_ITERATION_TOGGLE_SPECS)[number]>(
  SELF_ITERATION_TOGGLE_SPECS.map(spec => [spec.rowId, spec]),
)
const SELF_ITERATION_TOGGLE_BY_PKG = new Map<string, (typeof SELF_ITERATION_TOGGLE_SPECS)[number]>(
  SELF_ITERATION_TOGGLE_SPECS.map(spec => [spec.pkgName, spec]),
)

const PROTECTED_CONTROL_ROW_IDS = new Set([
  'dsh-ray-assistant-web-owner',
  'dsh-ray-owner-console',
  'dsh-ray-lark-channel',
  'dsh-ray-assistant-delivery',
  'dsh-ray-personal-assistant',
  'dsh-ray-assistant-policy',
  'dsh-ray-assistant-goals',
])

const PROTECTED_CONTROL_PACKAGE_NAMES = new Set([
  '@dsh-ray/assistant-web-owner',
  '@dsh-ray/owner-console',
  '@dsh-ray/lark-channel',
  '@dsh-ray/assistant-delivery',
  '@dsh-ray/personal-assistant',
  '@dsh-ray/assistant-policy',
  '@dsh-ray/assistant-goals',
])

const DREAMING_REQUIRED_STRING_FIELDS = ['provider', 'model', 'budgetId'] as const
const DREAMING_REQUIRED_SCOPE_FIELDS = ['preset', 'principalId', 'ownerRouteId'] as const
const DREAMING_MAX_BUDGET_AMOUNT = 10_000_000
const PATCH_CUSTOM_TAGS = [
  { tag: '!js', resolve: (value: string) => value },
  { tag: 'tag:yaml.org,2002:js', resolve: (value: string) => value },
]

function isYamlJsTag(tag: string | undefined): boolean {
  return tag === '!js' || tag === 'tag:yaml.org,2002:js'
}

function isNonEmptyPlainStringNode(node: unknown): boolean {
  if (isScalar(node)) {
    if (isYamlJsTag(node.tag)) return false
    return typeof node.value === 'string' && node.value.trim().length > 0
  }
  return typeof node === 'string' && node.trim().length > 0
}

function isCanonicalAbsolutePathOrJsNode(node: unknown): boolean {
  if (isScalar(node)) {
    if (isYamlJsTag(node.tag)) {
      return typeof node.value === 'string' && node.value.trim().length > 0
    }
    const val = node.value
    return typeof val === 'string' && val.length >= 1 && isAbsolute(val) && resolve(val) === val
  }
  return typeof node === 'string' && node.length >= 1 && isAbsolute(node) && resolve(node) === node
}

function hasDreamingRequiredFields(config: YAMLMap): boolean {
  const scopeNode = config.get('scope', true)
  if (!isMap(scopeNode)) return false
  if (!isCanonicalAbsolutePathOrJsNode(scopeNode.get('workspace', true))) return false
  for (const subKey of DREAMING_REQUIRED_SCOPE_FIELDS) {
    if (!isNonEmptyPlainStringNode(scopeNode.get(subKey, true))) return false
  }
  if (!isCanonicalAbsolutePathOrJsNode(config.get('databasePath', true))) return false
  for (const field of DREAMING_REQUIRED_STRING_FIELDS) {
    if (!isNonEmptyPlainStringNode(config.get(field, true))) return false
  }
  const budgetNode = config.get('budgetAmount', true)
  const budgetAmount = isScalar(budgetNode)
    ? (isYamlJsTag(budgetNode.tag) ? undefined : budgetNode.value)
    : budgetNode
  return typeof budgetAmount === 'number'
    && Number.isSafeInteger(budgetAmount)
    && budgetAmount >= 1
    && budgetAmount <= DREAMING_MAX_BUDGET_AMOUNT
}

export interface LarkBlindCredentialCardRequest {
  readonly siteId?: string
  readonly label?: string
  readonly loginUrl?: string
  readonly usernameHint?: string
  readonly secondaryIdentifierHint?: string
  readonly credentialScope?: string
  readonly callerSessionId?: string
  readonly ttlMs?: number
}

export interface LarkBlindCredentialCardReceipt {
  readonly sent: boolean
  readonly operationId?: string
  readonly messageId?: string
  readonly chatId?: string
  readonly expiresAt?: number
  readonly reason?: string
}

interface HostCredentialsRecordServiceLike {
  modifyRecord(
    key: string,
    mutate: (current: unknown) => Promise<unknown>,
  ): Promise<unknown>
}

export interface LarkChannelServiceOptions {
  env?: Readonly<Record<string, string | undefined>>
  createTransport?: (options: OfficialLarkTransportOptions) => LarkTransport
  writeLifecycleMarker?: (marker: LarkLifecycleMarker) => void
  dshHome?: string
  profile?: string
  runUpgrade?: (
    options: Readonly<{ dshHome: string; profile: string }>,
  ) => Promise<OwnerSelfIterationControlResult>
  loadAutoUpdateCli?: () => Promise<CliAutoUpdateModule | undefined>
  reconcilePollMs?: number
}

export type LarkLifecycleMarker = 'lark-channel: connected' | 'lark-channel: disconnected'

/** Emit one exact marker to stdout so systemd captures it in this Invocation's journal. */
export function writeLarkLifecycleMarker(marker: LarkLifecycleMarker): void {
  console.info(marker)
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    larkChannel: LarkChannelService
  }
}

interface Deferred {
  promise: Promise<void>
  resolve(): void
  reject(error: unknown): void
}

interface CredentialLeaseService {
  withSecret<T>(
    caller: Context,
    request: { handleId: string; purpose: string; ttlMs: number; idempotencyKey: string },
    callback: (value: string, signal: AbortSignal) => Promise<T>,
  ): Promise<T>
}

function credentialLeaseAbortCode(reason: unknown): 'disposed' | 'expired' | 'revoked' | undefined {
  if (reason === null || typeof reason !== 'object') return undefined
  const value = reason as { name?: unknown; code?: unknown }
  if (value.name !== 'CredentialLeaseAbortError') return undefined
  return value.code === 'disposed' || value.code === 'expired' || value.code === 'revoked'
    ? value.code
    : undefined
}

function deferred(): Deferred {
  let resolve!: () => void
  let reject!: (error: unknown) => void
  const promise = new Promise<void>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, resolve, reject }
}

function waitForAbort(signals: readonly AbortSignal[]): Promise<void> {
  if (signals.some(signal => signal.aborted)) return Promise.resolve()
  return new Promise(resolve => {
    const done = () => {
      for (const signal of signals) signal.removeEventListener('abort', done)
      resolve()
    }
    for (const signal of signals) signal.addEventListener('abort', done, { once: true })
  })
}

async function awaitWithAbort<T>(operation: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) throw signal.reason
  return await new Promise<T>((resolve, reject) => {
    const aborted = () => { cleanup(); reject(signal.reason) }
    const cleanup = () => signal.removeEventListener('abort', aborted)
    signal.addEventListener('abort', aborted, { once: true })
    void operation.then(value => { cleanup(); resolve(value) }, error => { cleanup(); reject(error) })
  })
}

export class LarkChannelService extends Service {
  static Config = Config

  private readonly ready = deferred()
  private readonly stopController = new AbortController()
  private readonly lifecycle: Promise<void>
  private adapter: LarkDeliveryAdapter | undefined
  private transport: LarkTransport | undefined
  private transportSignal: AbortSignal | undefined
  private activeAccount: string | undefined
  private activeTenant: string | undefined
  private readonly defaultUserQuestionTtlMs: number
  private readonly deliveryRef: AssistantDeliveryService
  private readonly optionsRef: LarkChannelServiceOptions
  private autoUpdateReconcileFlight: Promise<void> | undefined
  private slashCommandsReconcileFlight: Promise<void> | undefined
  private autoUpdatePollTimer: ReturnType<typeof setTimeout> | undefined
  private autoUpdatePollCount = 0
  private readonly allowedCalendarIds: ReadonlySet<string>
  private uxConfig: LarkUxConfig
  private disabled = false
  private active = true
  private startupFailed = false

  constructor(ctx: Context, input: import('./config.js').Config, options: LarkChannelServiceOptions = {}) {
    super(ctx, 'larkChannel')
    const delivery = ctx.get('assistantDelivery') as AssistantDeliveryService | undefined
    if (delivery === undefined) throw new Error('lark-channel: assistantDelivery service is required')
    this.deliveryRef = delivery
    this.optionsRef = options
    const config = Config(input) as Required<Omit<import('./config.js').Config, 'appSecretEnv' | 'credentialHandle'>>
      & Pick<import('./config.js').Config, 'appSecretEnv' | 'credentialHandle'>
    this.defaultUserQuestionTtlMs = config.userQuestionTtlMs
    this.allowedCalendarIds = new Set(config.allowedCalendarIds)
    this.uxConfig = extractLarkUxConfig(config)
    if (!config.enabled) {
      this.disabled = true
      this.lifecycle = Promise.resolve()
      this.ready.resolve()
      ctx.effect(() => () => { this.active = false }, 'lark-channel.disabled')
      return
    }
    const createTransport = options.createTransport ?? createOfficialLarkTransport
    const lifecycleMarker = options.writeLifecycleMarker ?? writeLarkLifecycleMarker
    if (typeof (delivery as { registerOwnerSelfIterationHandler?: unknown }).registerOwnerSelfIterationHandler === 'function') {
      ctx.effect(() => delivery.registerOwnerSelfIterationHandler!(
        request => this.handleOwnerSelfIterationControl(ctx, delivery, request, options),
      ), 'lark-channel.self-iteration-control')
    }
    if (config.credentialHandle !== undefined) {
      const credentials = ctx.get('credentialsKeychain') as CredentialLeaseService | undefined
      if (credentials === undefined) {
        throw new Error('lark-channel: credentialsKeychain service is required for credentialHandle')
      }
      this.lifecycle = this.runCredentialLifecycle(
        ctx, credentials, delivery, config, createTransport, lifecycleMarker,
      )
    } else {
      const envName = config.appSecretEnv
      const appSecret = envName === undefined ? undefined : (options.env ?? process.env)[envName]
      if (appSecret === undefined || appSecret.trim().length === 0) {
        throw new Error(`lark-channel: secret environment variable ${String(envName)} is missing or empty`)
      }
      this.lifecycle = this.runAdapter(delivery, config, createTransport, appSecret, undefined, lifecycleMarker)
    }
    void this.lifecycle.catch(error => this.rejectReady(error))
    ctx.effect(() => async () => {
      this.active = false
      // Teardown can reject an unobserved readiness promise while the Host is
      // already unwinding. Observe only this disposal race; genuine startup
      // failures before disposal must remain visible to the Host.
      if (!this.startupFailed) void this.ready.promise.catch(() => {})
      if (this.autoUpdatePollTimer !== undefined) {
        clearTimeout(this.autoUpdatePollTimer)
        this.autoUpdatePollTimer = undefined
      }
      this.stopController.abort(new Error('lark-channel stopped'))
      await this.lifecycle.catch(() => {})
    }, 'lark-channel.transport')
  }

  async whenReady(): Promise<void> {
    this.assertActive()
    await this.ready.promise
  }

  health(): LarkChannelHealth {
    this.assertActive()
    return this.adapter?.health() ?? {
      state: this.disabled ? 'disabled' : this.stopController.signal.aborted ? 'disconnected' : 'connecting',
      gapGeneration: 0,
    }
  }

  canApplyLiveUxUpdate(): boolean {
    return this.active && !this.disabled && !this.startupFailed
  }

  applyUxConfig(next: LarkUxConfig): void {
    this.uxConfig = { ...next }
    this.adapter?.updateUxConfig(this.uxConfig)
  }

  /**
   * Send an Owner-only DM Card 2.0 blind credential form that bypasses conversation
   * history, LLM context, and `~/.ray` and writes directly to Host `ctx.credentials`.
   */
  async sendBlindCredentialCard(
    request: LarkBlindCredentialCardRequest = {},
  ): Promise<LarkBlindCredentialCardReceipt> {
    if (!this.active) return { sent: false, reason: 'lark-channel-disposed' }
    if (this.disabled) return { sent: false, reason: 'lark-channel-disabled' }
    const adapter = this.adapter
    const transportSignal = this.transportSignal
    const account = this.activeAccount
    const tenant = this.activeTenant
    if (adapter === undefined || transportSignal === undefined || transportSignal.aborted
      || account === undefined || tenant === undefined || this.stopController.signal.aborted) {
      return { sent: false, reason: 'lark-channel-not-ready' }
    }
    const credentialScope = request.credentialScope ?? DEFAULT_CREDENTIAL_VAULT_SCOPE
    if (!isValidCredentialVaultScope(credentialScope)) {
      return { sent: false, reason: 'invalid-credential-scope' }
    }
    let siteId: string
    try {
      siteId = request.siteId === undefined || request.siteId.trim() === ''
        ? 'x'
        : normalizeVaultSiteId(request.siteId)
    } catch {
      return { sent: false, reason: 'invalid-site-id' }
    }
    const ttlMs = request.ttlMs ?? this.defaultUserQuestionTtlMs
    if (!Number.isSafeInteger(ttlMs) || ttlMs < 1_000 || ttlMs > 7 * 24 * 60 * 60 * 1_000) {
      return { sent: false, reason: 'invalid-ttl' }
    }
    const delivery = this.deliveryRef as AssistantDeliveryService & {
      resolveActiveOwnerDmTarget?: AssistantDeliveryService['resolveActiveOwnerDmTarget']
    }
    if (typeof delivery.resolveActiveOwnerDmTarget !== 'function') {
      return { sent: false, reason: 'owner-dm-resolver-unavailable' }
    }
    const target = delivery.resolveActiveOwnerDmTarget({
      channel: 'lark',
      account,
      tenant,
      ...(request.callerSessionId === undefined ? {} : { callerSessionId: request.callerSessionId }),
    })
    if (target === undefined) {
      return {
        sent: false,
        reason: request.callerSessionId !== undefined
          ? 'unauthorized-or-missing-owner-dm'
          : 'missing-active-owner-dm',
      }
    }
    const operationId = `vault_${randomUUID()}`
    const signal = AbortSignal.any([this.stopController.signal, transportSignal])
    return await adapter.sendBlindCredentialCard({
      operationId,
      chatId: target.chatId,
      ownerUser: target.ownerUser,
      credentialScope,
      siteId,
      ...(request.label === undefined ? {} : { label: request.label }),
      ...(request.loginUrl === undefined ? {} : { loginUrl: request.loginUrl }),
      ...(request.usernameHint === undefined ? {} : { usernameHint: request.usernameHint }),
      ...(request.secondaryIdentifierHint === undefined ? {} : { secondaryIdentifierHint: request.secondaryIdentifierHint }),
      ttlMs,
      signal,
    })
  }

  private async settleBlindCredential(
    input: LarkBlindCredentialSettlementInput,
  ): Promise<LarkBlindCredentialSettlementResult> {
    const credentials = this.ctx.get('credentials' as never) as HostCredentialsRecordServiceLike | undefined
    if (credentials === undefined || typeof credentials.modifyRecord !== 'function') {
      return { ok: false, message: '宿主机凭据服务（ctx.credentials）不可用，未写入凭据' }
    }
    const key = buildCredentialVaultKey(input.credentialScope, input.siteId)
    let savedMeta: {
      siteId: string
      label: string
      maskedUsername: string
      hasPassword: boolean
      hasTotp: boolean
      hasSecondaryIdentifier: boolean
      updatedAt: number
    } | undefined
    await credentials.modifyRecord(key, async current => {
      const existing = current !== undefined
        && current !== null
        && typeof current === 'object'
        && (current as { kind?: unknown }).kind === 'grant'
        && (current as { payload?: unknown }).payload !== null
        && typeof (current as { payload?: unknown }).payload === 'object'
        && !Array.isArray((current as { payload?: unknown }).payload)
        ? (current as { payload: Record<string, unknown> }).payload
        : undefined
      const existingString = (field: string): string | undefined => {
        const value = existing?.[field]
        return typeof value === 'string' && value.length > 0 ? value : undefined
      }
      const preset = defaultVaultSitePreset(input.siteId)
      const nextLabel = input.label !== '' ? input.label : (existingString('label') ?? preset.label)
      const nextLoginUrl = input.loginUrl !== '' ? input.loginUrl : (existingString('loginUrl') ?? preset.loginUrl)
      const nextPassword = input.password ?? existingString('password')
      const nextTotpSecret = input.totpSecret ?? existingString('totpSecret')
      const nextSecondaryIdentifier = input.secondaryIdentifier ?? existingString('secondaryIdentifier')
      const nextStorageStateJson = existingString('storageStateJson')
      const nextNotes = existingString('notes')
      const nextPayload: Record<string, unknown> = {
        schemaVersion: 1,
        siteId: input.siteId,
        label: nextLabel,
        loginUrl: nextLoginUrl,
        username: input.username,
        ...(nextPassword === undefined ? {} : { password: nextPassword }),
        ...(nextTotpSecret === undefined ? {} : { totpSecret: nextTotpSecret }),
        ...(nextSecondaryIdentifier === undefined ? {} : { secondaryIdentifier: nextSecondaryIdentifier }),
        ...(nextStorageStateJson === undefined ? {} : { storageStateJson: nextStorageStateJson }),
        ...(nextNotes === undefined ? {} : { notes: nextNotes }),
        updatedAt: input.updatedAt,
        updatedVia: 'lark-card',
      }
      savedMeta = {
        siteId: input.siteId,
        label: nextLabel,
        maskedUsername: maskAccountIdentifier(input.username),
        hasPassword: nextPassword !== undefined && nextPassword.length > 0,
        hasTotp: nextTotpSecret !== undefined && nextTotpSecret.length > 0,
        hasSecondaryIdentifier: nextSecondaryIdentifier !== undefined && nextSecondaryIdentifier.length > 0,
        updatedAt: input.updatedAt,
      }
      return {
        kind: 'grant',
        payload: nextPayload,
      }
    })
    if (savedMeta === undefined) {
      return { ok: false, message: '宿主机凭据写入未完成，请重试' }
    }
    return { ok: true, ...savedMeta }
  }

  /** Read one exact Calendar v4 page without disclosing the app credential. */
  async readCalendarEventPage(input: Readonly<{
    calendarId: string
    startTime: number
    endTime: number
    pageSize: number
    pageToken?: string
    signal: AbortSignal
  }>): Promise<unknown> {
    this.assertActive()
    this.assertCalendarAccess(input.calendarId)
    await awaitWithAbort(this.ready.promise, AbortSignal.any([input.signal, this.stopController.signal]))
    this.assertActive()
    this.assertCalendarAccess(input.calendarId)
    if (input.signal.aborted) throw input.signal.reason
    const transport = this.transport, transportSignal = this.transportSignal
    if (transport?.readCalendarEventPage === undefined || transportSignal === undefined) {
      throw new Error('lark-channel: Calendar v4 read capability is unavailable')
    }
    const signal = AbortSignal.any([input.signal, this.stopController.signal, transportSignal])
    signal.throwIfAborted()
    const result = await transport.readCalendarEventPage({ ...input, signal })
    signal.throwIfAborted()
    if (this.transport !== transport || this.transportSignal !== transportSignal) throw new Error('lark-channel: Calendar credential generation ended')
    this.assertActive()
    this.assertCalendarAccess(input.calendarId)
    if (input.signal.aborted) throw input.signal.reason
    return result
  }

  private async runAdapter(
    delivery: AssistantDeliveryService,
    config: Required<Omit<import('./config.js').Config, 'appSecretEnv' | 'credentialHandle'>>
      & Pick<import('./config.js').Config, 'appSecretEnv' | 'credentialHandle'>,
    createTransport: (options: OfficialLarkTransportOptions) => LarkTransport,
    appSecret: string,
    credentialSignal?: AbortSignal,
    lifecycleMarker: (marker: LarkLifecycleMarker) => void = writeLarkLifecycleMarker,
  ): Promise<void> {
    const transport = createTransport({
      appId: config.appId,
      appSecret,
      domain: config.domain,
      handshakeTimeoutMs: config.handshakeTimeoutMs,
      requestTimeoutMs: config.requestTimeoutMs,
      imageDownloadTimeoutMs: config.imageDownloadTimeoutMs,
    })
    const generation = new AbortController()
    this.transportSignal = AbortSignal.any([generation.signal, this.stopController.signal, ...(credentialSignal ? [credentialSignal] : [])])
    this.transport = transport
    this.activeAccount = config.account
    this.activeTenant = config.tenant
    const ux = this.uxConfig
    const adapter = new LarkDeliveryAdapter({
      account: config.account,
      tenant: config.tenant,
      requireMentionInGroups: ux.requireMentionInGroups,
      groupTopicThreads: ux.groupTopicThreads,
      maxTextBytes: ux.maxTextBytes,
      staleAfterMs: ux.staleAfterMs,
    }, transport, {
      // These exact stdout markers are consumed from one fresh systemd
      // Invocation journal. Cordis' built-in logger only buffers unless a
      // console exporter is installed, so it cannot be the readiness source.
      onConnected: () => {
        lifecycleMarker('lark-channel: connected')
        void this.reconcileAutoUpdateStatus(this.ctx)
        void this.reconcileSlashCommands(this.ctx)
      },
      onDisconnected: () => lifecycleMarker('lark-channel: disconnected'),
      approvalSecret: appSecret,
      progressCredentialFingerprint: createHash('sha256')
        .update(JSON.stringify([config.appId, config.domain, appSecret])).digest('hex'),
      showProgress: ux.showProgress,
      progressDetails: ux.progressDetails,
      progressForegroundDelayMs: ux.progressForegroundDelayMs,
      showBackgroundProgress: ux.showBackgroundProgress,
      statusReactions: ux.statusReactions,
      userQuestionTtlMs: config.userQuestionTtlMs,
      settleApproval: value => delivery.settleApproval(value),
      recoverApprovalSettlement: value => delivery.recoverApprovalSettlement(value),
      settleModelSelection: value => delivery.settleModelSelection(value),
      awaitModelSelection: (value, signal) => delivery.awaitModelSelection(value, signal),
      settlePermissionSelection: value => delivery.settlePermissionSelection(value),
      loadModelPicker: value => delivery.getModelPickerForCallback(value),
      loadModelPickerSlots: value => delivery.getModelPickerSlotsForCallback(value),
      advanceModelPicker: value => delivery.advanceModelPickerForCallback(value),
      settleConfigAction: value => delivery.settleConfigAction(value),
      verifyOwnerDmOperator: value => typeof delivery.isVerifiedOwnerDmOperator === 'function'
        ? delivery.isVerifiedOwnerDmOperator(value)
        : false,
      settleBlindCredential: value => this.settleBlindCredential(value),
    })
    this.adapter = adapter
    let unregister: (() => Promise<void>) | undefined
    try {
      unregister = await delivery.registerAdapter(adapter)
      this.ready.resolve()
      await waitForAbort(credentialSignal === undefined
        ? [this.stopController.signal]
        : [this.stopController.signal, credentialSignal])
    } catch (error) {
      // A stopped registry means the whole plugin tree is tearing down (often
      // because an earlier plugin failed to load, e.g. the web server hit
      // EADDRINUSE). Registering our adapter into that teardown is not the real
      // failure, so do not re-throw it as this service's fatal cause and mask
      // the true one; settle ready and unwind quietly.
      if (error instanceof DeliveryAdapterRegistryStoppedError) {
        this.ready.resolve()
        return
      }
      this.rejectReady(error)
      throw error
    } finally {
      generation.abort(new Error('lark-channel credential generation ended'))
      if (this.transport === transport) { this.transport = undefined; this.transportSignal = undefined }
      if (this.adapter === adapter) { this.adapter = undefined }
      await unregister?.()
    }
  }

  private async runCredentialLifecycle(
    ctx: Context,
    credentials: CredentialLeaseService,
    delivery: AssistantDeliveryService,
    config: Required<Omit<import('./config.js').Config, 'appSecretEnv' | 'credentialHandle'>>
      & Pick<import('./config.js').Config, 'appSecretEnv' | 'credentialHandle'>,
    createTransport: (options: OfficialLarkTransportOptions) => LarkTransport,
    lifecycleMarker: (marker: LarkLifecycleMarker) => void,
  ): Promise<void> {
    while (!this.stopController.signal.aborted) {
      let renew = false
      await credentials.withSecret(ctx, {
        handleId: config.credentialHandle!,
        purpose: config.credentialPurpose,
        ttlMs: config.credentialLeaseMs,
        idempotencyKey: `lark-channel:${config.account}:lease:${randomUUID()}`,
      }, async (appSecret, credentialSignal) => {
        await this.runAdapter(delivery, config, createTransport, appSecret, credentialSignal, lifecycleMarker)
        renew = credentialSignal.aborted && credentialLeaseAbortCode(credentialSignal.reason) === 'expired'
      })
      if (!renew) return
    }
  }

  private assertActive(): void {
    if (!this.active) throw new Error('lark-channel service is disposed')
  }

  private rejectReady(error: unknown): void {
    if (this.active && !this.stopController.signal.aborted) this.startupFailed = true
    this.ready.reject(error)
  }

  private assertCalendarAccess(calendarId: string): void {
    if (!this.allowedCalendarIds.has(calendarId)) {
      throw new Error('lark-channel: Calendar ID is not explicitly authorized')
    }
  }

  private reconcileAutoUpdateStatus(ctx: Context): Promise<void> {
    if (this.autoUpdateReconcileFlight !== undefined) return this.autoUpdateReconcileFlight
    const flight = this.runAutoUpdateReconcile(ctx)
      .catch(error => {
        ctx.logger.warn(`lark-channel: auto-update reconcile failed: ${error instanceof Error ? error.message : String(error)}`)
      })
      .finally(() => {
        if (this.autoUpdateReconcileFlight === flight) this.autoUpdateReconcileFlight = undefined
      })
    this.autoUpdateReconcileFlight = flight
    return flight
  }

  private reconcileSlashCommands(ctx: Context): Promise<void> {
    if (this.slashCommandsReconcileFlight !== undefined) return this.slashCommandsReconcileFlight
    const flight = this.runSlashCommandsReconcile(ctx)
      .catch(error => {
        ctx.logger.warn(`lark-channel: slash command reconcile failed: ${error instanceof Error ? error.message : String(error)}`)
      })
      .finally(() => {
        if (this.slashCommandsReconcileFlight === flight) this.slashCommandsReconcileFlight = undefined
      })
    this.slashCommandsReconcileFlight = flight
    return flight
  }

  private async runSlashCommandsReconcile(ctx: Context): Promise<void> {
    const transport = this.transport
    const transportSignal = this.transportSignal
    if (transport === undefined || transportSignal === undefined || transportSignal.aborted || this.stopController.signal.aborted) {
      return
    }
    if (typeof transport.listSlashCommands !== 'function') return
    const delivery = this.deliveryRef as { listSlashCommands?: () => readonly LarkSlashCommandDescriptor[] }
    const desired = typeof delivery.listSlashCommands === 'function'
      ? toLarkSlashCommandSpecs(delivery.listSlashCommands())
      : getCanonicalLarkSlashCommandSpecs()
    const signal = AbortSignal.any([this.stopController.signal, transportSignal])
    const result = await reconcileLarkSlashCommands(transport, { desired, signal })
    if (result.status === 'skipped-permission-denied') {
      ctx.logger.info('lark-channel: skipped slash command reconciliation (missing application:app_slash_command scope)')
      return
    }
    if (result.status === 'failed') {
      ctx.logger.warn(`lark-channel: slash command reconcile incomplete (${result.errorCode ?? 'unknown'}): ${result.errorMessage ?? 'failed'}`)
      return
    }
    if (result.status === 'reconciled'
      && (result.created.length > 0 || result.updated.length > 0 || result.deleted.length > 0)) {
      ctx.logger.info(
        `lark-channel: reconciled slash commands created=${result.created.length} updated=${result.updated.length} deleted=${result.deleted.length}`,
      )
    }
  }

  private scheduleAutoUpdatePoll(ctx: Context): void {
    if (!this.active || this.stopController.signal.aborted) return
    if (this.autoUpdatePollTimer !== undefined || this.autoUpdatePollCount >= 400) return
    this.autoUpdatePollCount += 1
    const delayMs = this.optionsRef.reconcilePollMs ?? 3_000
    this.autoUpdatePollTimer = setTimeout(() => {
      this.autoUpdatePollTimer = undefined
      void this.reconcileAutoUpdateStatus(ctx)
    }, delayMs)
    this.autoUpdatePollTimer.unref?.()
  }

  private clearAutoUpdatePoll(): void {
    if (this.autoUpdatePollTimer !== undefined) {
      clearTimeout(this.autoUpdatePollTimer)
      this.autoUpdatePollTimer = undefined
    }
    this.autoUpdatePollCount = 0
  }

  private async runAutoUpdateReconcile(ctx: Context): Promise<void> {
    const transport = this.transport
    const transportSignal = this.transportSignal
    if (transport === undefined || transportSignal === undefined || transportSignal.aborted || this.stopController.signal.aborted) {
      return
    }
    const env = this.optionsRef.env ?? process.env
    const { dshHome } = resolveDshTarget(ctx, this.deliveryRef, this.optionsRef, env)
    if (!dshHome || !isAbsolute(dshHome)) return

    const cli = await (this.optionsRef.loadAutoUpdateCli
      ? this.optionsRef.loadAutoUpdateCli()
      : loadCliAutoUpdateModule(env))
    if (cli === undefined) return

    const pending = await cli.inspectPendingAutoUpdateNotification(dshHome)
    if (pending === undefined) {
      this.clearAutoUpdatePoll()
      return
    }
    if (pending.notify.channel !== undefined && pending.notify.channel !== 'lark') {
      this.clearAutoUpdatePoll()
      return
    }
    if (pending.notify.account !== undefined && this.activeAccount !== undefined
      && pending.notify.account !== this.activeAccount) {
      this.clearAutoUpdatePoll()
      return
    }
    if (!pending.ready || pending.message === undefined) {
      this.scheduleAutoUpdatePoll(ctx)
      return
    }
    this.clearAutoUpdatePoll()

    const chatId = pending.notify.chatId ?? pending.notify.conversation?.chat
    if (!chatId) return

    const sendSignal = AbortSignal.any([this.stopController.signal, transportSignal])
    const requestKey = `auto-update:${pending.notify.runId}:${pending.status ?? 'done'}`
    const commandCard = tryBuildLarkCommandCard(pending.message)
    let sendInput: LarkSendInput = { text: pending.message }
    if (commandCard !== undefined) {
      const candidate: LarkSendInput = { commandCard }
      if (Buffer.byteLength(renderLarkMessage(candidate).content, 'utf8') <= LARK_APPROVAL_CARD_MAX_BYTES) {
        sendInput = candidate
      }
    }
    try {
      await transport.send(chatId, sendInput, { requestKey, signal: sendSignal })
    } catch (error) {
      if (error instanceof LarkTransportError && error.code === 'format_error' && 'commandCard' in sendInput) {
        await transport.send(chatId, { text: pending.message }, { requestKey: `${requestKey}:fallback`, signal: sendSignal })
      } else {
        throw error
      }
    }
    await cli.clearAutoUpdateNotifyMarker(dshHome, pending.notify.runId)
  }

  private async handleOwnerSelfIterationControl(
    ctx: Context,
    delivery: AssistantDeliveryService,
    request: Readonly<OwnerSelfIterationControlRequest>,
    options: LarkChannelServiceOptions,
  ): Promise<OwnerSelfIterationControlResult> {
    const ownerConsole = ctx.get('ownerConsole' as never) as Readonly<{
      controlSelfIteration?: (
        action: OwnerSelfIterationControlRequest['action'],
        confirmed: boolean,
      ) => Promise<Readonly<{
        ok: boolean
        state?: 'enabled' | 'disabled' | 'upgraded'
        error?: string
        reason?: string
        note?: string
        message?: string
      }>>
      handleControlAction?: (req: Readonly<Record<string, unknown>>) => Promise<OwnerSelfIterationControlResult>
    }> | undefined
    const env = options.env ?? process.env
    const resolvedTarget = resolveDshTarget(ctx, delivery, options, env)
    const { dshHome } = resolvedTarget
    const controlTarget = validDshControlTarget(resolvedTarget)

    if (request.action === 'enableSelfIteration' || request.action === 'disableSelfIteration') {
      if (typeof ownerConsole?.controlSelfIteration === 'function') {
        const result = await ownerConsole.controlSelfIteration(request.action, true)
        return toOwnerSelfIterationResult(result)
      }
      if (typeof ownerConsole?.handleControlAction === 'function') {
        return toOwnerSelfIterationResult(await ownerConsole.handleControlAction(Object.freeze({
          ownerAuthorized: true,
          action: request.action,
        })))
      }
    }

    const notify = {
      channel: request.channel ?? 'lark',
      account: request.account ?? this.activeAccount ?? 'default',
      ...(request.chatId !== undefined ? { chatId: request.chatId } : {}),
      ...(request.conversation !== undefined ? { conversation: request.conversation } : {}),
      ...(request.principal !== undefined ? { principal: request.principal } : {}),
      ownerPrincipal: request.principalId,
    }

    if (request.action === 'upgradeAssistantAndRecover' && typeof options.runUpgrade === 'function') {
      if (controlTarget === undefined) {
        return {
          ok: false,
          error: CONTROL_TARGET_UNCONFIGURED_MESSAGE,
          reason: 'control-target-unconfigured',
        }
      }
      return await options.runUpgrade(controlTarget)
    }

    if (request.action === 'upgradeAssistantAndRecover' && typeof ownerConsole?.handleControlAction === 'function') {
      const result = toOwnerSelfIterationResult(await ownerConsole.handleControlAction(Object.freeze({
        ownerAuthorized: true,
        action: request.action,
        notify,
      })))
      if (result.ok && this.transport !== undefined) {
        this.autoUpdatePollCount = 0
        void this.reconcileAutoUpdateStatus(ctx)
      }
      return result
    }

    if (request.action === 'upgradeAssistantAndRecover' && typeof ownerConsole?.controlSelfIteration === 'function') {
      const result = toOwnerSelfIterationResult(
        await ownerConsole.controlSelfIteration('upgradeAssistantAndRecover', true),
      )
      if (result.ok && this.transport !== undefined) {
        this.autoUpdatePollCount = 0
        void this.reconcileAutoUpdateStatus(ctx)
      }
      return result
    }

    if (controlTarget === undefined) {
      return {
        ok: false,
        error: CONTROL_TARGET_UNCONFIGURED_MESSAGE,
        reason: 'control-target-unconfigured',
      }
    }
    if (request.action === 'enableSelfIteration' || request.action === 'disableSelfIteration') {
      return await applySelfIterationProfileToggle({
        dshHome: controlTarget.dshHome,
        profile: controlTarget.profile,
        enable: request.action === 'enableSelfIteration',
      })
    }
    const result = await runDefaultAssistantUpgrade({
      dshHome: controlTarget.dshHome,
      profile: controlTarget.profile,
      env,
      notify,
      ...(options.loadAutoUpdateCli ? { loadAutoUpdateCli: options.loadAutoUpdateCli } : {}),
    })
    if (result.ok && this.transport !== undefined && dshHome !== undefined) {
      this.autoUpdatePollCount = 0
      void this.reconcileAutoUpdateStatus(ctx)
    }
    return result
  }
}

const CONTROL_TARGET_UNCONFIGURED_MESSAGE = [
  '当前运行环境未检测到有效的 DSH 目录（DSH_HOME）或 Profile 名称，无法定位要升级的助手实例。',
  '请按以下方式操作：',
  '- 一键升级 CLI 与全部 Profile：在助手主机终端执行 dsh-ray update --all --yes',
  '- 仅升级单个 Profile：在主机终端执行 dsh-ray upgrade --profile <名称> --yes',
  '（如已通过 systemd/launchd 托管，请确认服务配置中包含 DSH_HOME 与 --profile 参数后再在飞书发送 /update。）',
].join('\n')

function nonEmptyString(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const trimmed = value.trim()
  return trimmed.length > 0 ? trimmed : undefined
}

function validDshControlTarget(
  target: Readonly<{ dshHome?: string; profile?: string }>,
): { dshHome: string; profile: string } | undefined {
  const { dshHome, profile } = target
  if (!dshHome || !isAbsolute(dshHome) || !profile || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/u.test(profile)) {
    return undefined
  }
  return { dshHome, profile }
}

function toOwnerSelfIterationResult(result: Readonly<{
  ok: boolean
  state?: 'enabled' | 'disabled' | 'upgraded'
  error?: string
  reason?: string
  note?: string
  message?: string
}>): OwnerSelfIterationControlResult {
  const message = result.note ?? result.message
  return {
    ok: result.ok,
    ...(result.state === undefined ? {} : { state: result.state }),
    ...(result.error === undefined ? {} : { error: result.error }),
    ...(result.reason === undefined ? {} : { reason: result.reason }),
    ...(message === undefined ? {} : { message }),
  }
}

function inferDshTargetFromProfileDir(profileDir: string | undefined): { dshHome: string; profile: string } | undefined {
  if (!profileDir || !isAbsolute(profileDir)) return undefined
  const normalized = resolve(profileDir)
  if (basename(dirname(normalized)) !== 'profiles') return undefined
  return {
    dshHome: dirname(dirname(normalized)),
    profile: basename(normalized),
  }
}

function extractProfileCliArg(argv: readonly string[]): string | undefined {
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i]
    if (token === '--profile') {
      const candidate = nonEmptyString(argv[i + 1])
      if (candidate !== undefined && !candidate.startsWith('-')) return candidate
    } else if (typeof token === 'string' && token.startsWith('--profile=')) {
      const candidate = nonEmptyString(token.slice('--profile='.length))
      if (candidate !== undefined) return candidate
    }
  }
  return undefined
}

function resolveDshTarget(
  ctx: Context,
  delivery: AssistantDeliveryService,
  options: LarkChannelServiceOptions,
  env: Readonly<Record<string, string | undefined>>,
): { dshHome?: string; profile?: string } {
  const profileContext = ctx.get('profileContext' as never) as Readonly<{
    home?: unknown
    name?: unknown
    dir?: unknown
  }> | undefined
  const settings = ctx.get('settings' as never) as Readonly<{ documentPath?: unknown }> | undefined
  const settingsDocPath = nonEmptyString(settings?.documentPath)
  const settingsProfileDir = settingsDocPath !== undefined && isAbsolute(settingsDocPath)
    ? dirname(settingsDocPath)
    : undefined
  const reloadProfilePath = (delivery as unknown as { config?: { inProcessReload?: { profilePath?: string } } })
    .config?.inProcessReload?.profilePath

  const inferredCtx = inferDshTargetFromProfileDir(nonEmptyString(profileContext?.dir))
  const inferredSettings = inferDshTargetFromProfileDir(settingsProfileDir)
  const inferredReload = inferDshTargetFromProfileDir(nonEmptyString(reloadProfilePath))
  const isLiveProcessEnv = options.env === undefined
  const argvProfile = isLiveProcessEnv ? extractProfileCliArg(process.argv) : undefined
  const inferredCwd = isLiveProcessEnv ? inferDshTargetFromProfileDir(process.cwd()) : undefined

  const dshHome = nonEmptyString(options.dshHome)
    ?? nonEmptyString(env.DSH_HOME)
    ?? nonEmptyString(profileContext?.home)
    ?? inferredCtx?.dshHome
    ?? inferredSettings?.dshHome
    ?? inferredReload?.dshHome
    ?? inferredCwd?.dshHome
  const profile = nonEmptyString(options.profile)
    ?? nonEmptyString(env.DSH_PROFILE)
    ?? nonEmptyString(profileContext?.name)
    ?? inferredCtx?.profile
    ?? inferredSettings?.profile
    ?? inferredReload?.profile
    ?? argvProfile
    ?? inferredCwd?.profile
  return {
    ...(dshHome === undefined ? {} : { dshHome }),
    ...(profile === undefined ? {} : { profile }),
  }
}

async function atomicWriteControlPatch(path: string, value: string): Promise<void> {
  const temporary = join(dirname(path),
    `.cordis.patch.yml.lark-control-${process.pid}-${randomBytes(8).toString('hex')}`)
  let created = false
  try {
    const file = await open(temporary, 'wx', 0o600)
    created = true
    try {
      await file.chmod(0o600)
      await file.writeFile(value, 'utf8')
      await file.sync()
    } finally {
      await file.close()
    }
    await rename(temporary, path)
    const dir = await open(dirname(path), 'r')
    try { await dir.sync() }
    finally { await dir.close() }
  } catch (error) {
    if (created) await rm(temporary, { force: true })
    throw error
  }
}

async function assertRealNonSymlinkDirectory(targetPath: string, label: string): Promise<void> {
  const st = await lstat(targetPath)
  if (st.isSymbolicLink() || !st.isDirectory()) {
    throw new Error(`${label} 必须是真实目录（禁止符号链接）：${targetPath}`)
  }
}

async function assertRealNonSymlinkFile(targetPath: string, label: string): Promise<void> {
  const st = await lstat(targetPath)
  if (st.isSymbolicLink() || !st.isFile()) {
    throw new Error(`${label} 必须是普通文件（禁止符号链接）：${targetPath}`)
  }
}

/** Toggle Contract 1 self-iteration rows in `cordis.patch.yml` while leaving protected rows & ownerRoutes intact. */
export async function applySelfIterationProfileToggle(input: Readonly<{
  dshHome: string
  profile: string
  enable: boolean
}>): Promise<OwnerSelfIterationControlResult> {
  if (!isAbsolute(input.dshHome) || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/u.test(input.profile)) {
    return { ok: false, error: '无效的 dshHome 或 profile。', reason: 'invalid-target' }
  }
  const resolvedHome = resolve(input.dshHome)
  try {
    await assertRealNonSymlinkDirectory(resolvedHome, 'dshHome')
    const canonicalHome = await realpath(resolvedHome)
    return await withDshHomeLifecycleLock(canonicalHome, async () => {
      const profilesDir = join(canonicalHome, 'profiles')
      await assertRealNonSymlinkDirectory(profilesDir, 'profiles 目录')
      const profileDir = join(profilesDir, input.profile)
      await assertRealNonSymlinkDirectory(profileDir, `profile 目录 (${input.profile})`)
      const patchPath = join(profileDir, 'cordis.patch.yml')
      await assertRealNonSymlinkFile(patchPath, 'cordis.patch.yml')
      const source = await readFile(patchPath, 'utf8')
      const document = parseDocument(source, { uniqueKeys: true, customTags: PATCH_CUSTOM_TAGS })
      if (document.errors.length > 0 || !isSeq(document.contents)) {
        return { ok: false, error: '目标 profile 的 cordis.patch.yml 格式无效，已中止修改。', reason: 'invalid-patch' }
      }
      const rowsToToggle: Array<{ row: YAMLMap; rowId: string }> = []
      const seen = new Set<YAMLMap>()
      const collectRow = (candidate: unknown) => {
        if (!isMap(candidate) || seen.has(candidate)) return
        const id = candidate.get('id')
        const name = candidate.get('name')
        if (typeof id === 'string' && PROTECTED_CONTROL_ROW_IDS.has(id)) return
        if (typeof name === 'string' && PROTECTED_CONTROL_PACKAGE_NAMES.has(name)) return
        const spec = (typeof id === 'string' ? SELF_ITERATION_TOGGLE_BY_ID.get(id) : undefined)
          ?? (typeof name === 'string' ? SELF_ITERATION_TOGGLE_BY_PKG.get(name) : undefined)
        if (spec === undefined) return
        seen.add(candidate)
        rowsToToggle.push({ row: candidate, rowId: spec.rowId })
      }
      for (const item of document.contents.items) {
        collectRow(item)
        if (isMap(item)) {
          const inserted = item.get('insert', true)
          if (isSeq(inserted)) {
            for (const sub of inserted.items) collectRow(sub)
          }
        }
      }
      let updatedCount = 0
      for (const { row, rowId } of rowsToToggle) {
        updatedCount += 1
        const cfg = row.get('config', true)
        if (input.enable) {
          row.delete('disabled')
          if (isMap(cfg)) {
            const cfgMap = cfg as YAMLMap
            if (rowId === 'dsh-ray-assistant-dreaming') {
              if (hasDreamingRequiredFields(cfgMap)) {
                cfgMap.set('enabled', true)
              }
              if (cfgMap.has('retired')) {
                cfgMap.delete('retired')
              }
            } else if (cfgMap.get('enabled') === false || rowId === 'dsh-ray-assistant-work-items') {
              cfgMap.set('enabled', true)
            }
          } else if (rowId === 'dsh-ray-assistant-work-items') {
            row.set('config', document.createNode({ enabled: true }))
          }
        } else {
          row.set('disabled', true)
          if (isMap(cfg)) {
            if (rowId === 'dsh-ray-assistant-work-items' || cfg.has('enabled')) {
              (cfg as YAMLMap).set('enabled', false)
            }
          } else if (rowId === 'dsh-ray-assistant-work-items') {
            row.set('config', document.createNode({ enabled: false }))
          }
        }
      }
      if (updatedCount === 0) {
        return { ok: false, error: '目标 profile 中未找到可切换的自迭代组件配置。', reason: 'no-toggle-targets' }
      }
      await assertRealNonSymlinkFile(patchPath, 'cordis.patch.yml')
      await atomicWriteControlPatch(patchPath, document.toString({ lineWidth: 0 }))
      return {
        ok: true,
        state: input.enable ? 'enabled' : 'disabled',
        message: input.enable
          ? `已开启 profile ${input.profile} 的自迭代能力（更新 ${updatedCount} 项配置，受保护交互与路由保持不变）。`
          : `已关闭 profile ${input.profile} 的自迭代能力（更新 ${updatedCount} 项配置，受保护交互与路由保持可用）。`,
      }
    })
  } catch (error) {
    return {
      ok: false,
      error: error instanceof Error ? error.message : String(error),
      reason: 'toggle-failed',
    }
  }
}

async function runDefaultAssistantUpgrade(input: Readonly<{
  dshHome: string
  profile: string
  env: Readonly<Record<string, string | undefined>>
  notify?: {
    channel: string
    account: string
    chatId?: string
    conversation?: Readonly<{ kind?: string; chat: string }>
    principal?: Readonly<Record<string, unknown>> | string
    ownerPrincipal?: string
  }
  loadAutoUpdateCli?: () => Promise<CliAutoUpdateModule | undefined>
}>): Promise<OwnerSelfIterationControlResult> {
  const cli = await (input.loadAutoUpdateCli ? input.loadAutoUpdateCli() : loadCliAutoUpdateModule(input.env))
  if (cli === undefined) {
    return {
      ok: false,
      error: '未找到支持后台自动升级的 @dsh-ray/cli，请先安装或升级全局 dsh-ray（npm install -g @dsh-ray/cli@latest）。',
      reason: 'auto-update-cli-unavailable',
    }
  }
  try {
    const result = await cli.launchUnattendedAutoUpgrade({
      dshHome: input.dshHome,
      profile: input.profile,
      env: input.env,
      ...(input.notify !== undefined ? { notify: input.notify } : {}),
    })
    if (result.ok) {
      return {
        ok: true,
        state: 'upgraded',
        message: result.message,
      }
    }
    return {
      ok: false,
      error: result.error ?? result.message,
      reason: 'auto-update-launch-failed',
    }
  } catch (error) {
    return {
      ok: false,
      error: error instanceof Error ? error.message : String(error),
      reason: 'auto-update-launch-failed',
    }
  }
}

export const LarkConfig = Config
