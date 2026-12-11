import type { Context } from '@deepseek-ai/cordis'
import {
  Config,
  extractLarkUxConfig,
  hasOnlyLarkUxChanges,
  LARK_UX_VOLATILE_FIELDS,
  type LarkUxConfig,
} from './config.js'
import {
  LarkChannelService,
  type LarkBlindCredentialCardReceipt,
  type LarkBlindCredentialCardRequest,
} from './service.js'
import { version } from './version.js'

export const name = 'dsh-ray-lark-channel'
export const inject = ['assistantDelivery']
export {
  Config,
  extractLarkUxConfig,
  hasOnlyLarkUxChanges,
  LARK_UX_VOLATILE_FIELDS,
  LarkChannelService,
  version,
}
export type {
  LarkBlindCredentialCardReceipt,
  LarkBlindCredentialCardRequest,
  LarkUxConfig,
}
export * from './types.js'
export {
  LarkDeliveryAdapter,
  type LarkBlindCredentialSettlementInput,
  type LarkBlindCredentialSettlementResult,
} from './adapter.js'
export * from './approval.js'
export * from './config-picker.js'
export * from './credential-vault-card.js'
export * from './setup-profile.js'
export * from './supervised-growth-profile.js'
export * from './launchd.js'
export * from './resident.js'
export * from './systemd.js'
export * from './windows-task.js'
export * from './slash-commands.js'
export {
  DEFAULT_LARK_APP_AVATAR_URL,
  createKeychainWriteRequest,
  createLarkRegistrationOptions,
  createSecretServiceWriteRequest,
  createWindowsDpapiWriteRequest,
  assertLinuxSecretServiceAvailable,
  assertLinuxProtectedFileAvailable,
  credentialProviderForPlatform,
  formatLarkSetupError,
  isMainEntry,
  matchOwnerHandshake,
  parseLarkSetupArgs,
  preflightLarkCredentialProvider,
  readSecretFromRawTerminal,
  retryDeferredLarkCredentialCleanup,
  selectLarkCredentialProvider,
  runLarkSetup,
} from './setup.js'
export type { LarkSetupRuntime, RawSecretTerminalOptions } from './setup.js'
export {
  SUPERVISED_GROWTH_LIFECYCLE_ATTESTATION_PROTOCOL,
  SUPERVISED_GROWTH_MANAGED_AUTOMATION_PROJECTION_PROTOCOL,
  assertSupervisedGrowthAutomationGuard,
  captureSupervisedGrowthLifecycleAttestation,
  commitSupervisedGrowthPatch,
  expectedSupervisedGrowthManagedAutomationDigest,
  expectedSupervisedGrowthRecoveryBootstrap,
  parseSupervisedGrowthSetupArgs,
  runSupervisedGrowthSetup,
  selectUniqueOwnerBinding,
  supervisedGrowthLifecycleAttestationDigest,
  verifySupervisedGrowthLifecycleSuccessor,
} from './supervised-growth-setup.js'
export type {
  SupervisedGrowthLifecycleAttestation,
  SupervisedGrowthLifecycleAttestationDependencies,
  SupervisedGrowthLifecycleAttestationInput,
  SupervisedGrowthManagedAutomationProjection,
  SupervisedGrowthManagedAutomationProjectionRecord,
} from './supervised-growth-setup.js'

// Installation-only maintenance must not turn optional Automations/Policy peers
// into eager dependencies of the ordinary Lark adapter.
export async function deriveScannerRetirementConfiguration(input: Parameters<typeof import('./rsi-scanner-retirement-config.js').deriveScannerRetirementConfiguration>[0]) {
  return (await import('./rsi-scanner-retirement-config.js')).deriveScannerRetirementConfiguration(input)
}
export async function captureScannerRetirementPlan(input: Parameters<typeof import('./rsi-scanner-retirement-stage.js').captureScannerRetirementPlan>[0]) {
  return (await import('./rsi-scanner-retirement-stage.js')).captureScannerRetirementPlan(input)
}
export async function applyScannerRetirementPlan(input: Parameters<typeof import('./rsi-scanner-retirement-stage.js').applyScannerRetirementPlan>[0]) {
  return (await import('./rsi-scanner-retirement-stage.js')).applyScannerRetirementPlan(input)
}
export async function verifyScannerRetirementPersistence(input: Parameters<typeof import('./rsi-scanner-retirement-stage.js').verifyScannerRetirementPersistence>[0]) {
  return (await import('./rsi-scanner-retirement-stage.js')).verifyScannerRetirementPersistence(input)
}
export type { ScannerRetirementPlan, ScannerRetirementCompletion, ScannerRetirementCapture } from './rsi-scanner-retirement-stage.js'

export function apply(ctx: Context, config: import('./config.js').Config): void {
  let liveInput: import('./config.js').Config = config
  let currentNormalized: import('./config.js').Config
  try {
    currentNormalized = Config(config)
  } catch (error) {
    // A rejected configuration must stay recoverable: never brick the loader tree,
    // just leave the connector disabled until the owner fixes the entry.
    ctx.logger.error(`dsh-ray-lark-channel: configuration rejected; connector stays disabled: ${error instanceof Error ? error.message : String(error)}`)
    return
  }

  let activeService: LarkChannelService | undefined
  if (typeof ctx.on === 'function') {
    ctx.on('loader/volatile-update' as never, () => {
      try {
        const nextNormalized = Config(liveInput)
        if (!hasOnlyLarkUxChanges(currentNormalized, nextNormalized)) {
          return
        }
        currentNormalized = nextNormalized
        if (activeService?.canApplyLiveUxUpdate()) {
          activeService.applyUxConfig(extractLarkUxConfig(nextNormalized))
        }
      } catch (error) {
        ctx.logger.warn(`${name}: volatile UX update skipped (${error instanceof Error ? error.message : String(error)})`)
      }
    })
    ctx.on('internal/update', (nextConfig, next) => {
      let nextNormalized: import('./config.js').Config
      try {
        nextNormalized = Config(nextConfig)
      } catch {
        return next()
      }
      if (!hasOnlyLarkUxChanges(currentNormalized, nextNormalized)) {
        return next()
      }
      if (activeService !== undefined && !activeService.canApplyLiveUxUpdate()) {
        return next()
      }
      liveInput = nextConfig
      currentNormalized = nextNormalized
      if (activeService?.canApplyLiveUxUpdate()) {
        activeService.applyUxConfig(extractLarkUxConfig(nextNormalized))
      }
      return undefined
    })
  }

  if (currentNormalized.enabled && currentNormalized.credentialHandle !== undefined) {
    ctx.inject(['credentialsKeychain'], (credentialsCtx) => {
      activeService = new LarkChannelService(credentialsCtx, currentNormalized)
    })
    return
  }
  activeService = new LarkChannelService(ctx, currentNormalized)
}

const plugin = { name, inject, Config, apply }

export default plugin
