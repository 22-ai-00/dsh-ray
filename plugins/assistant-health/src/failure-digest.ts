import { createHash } from 'node:crypto'
import type { AssistantHealthReport, HealthProviderId, HealthSeverity } from './service.js'

export interface BackgroundFailureDigestItem {
  readonly providerId: HealthProviderId
  readonly code: string
  readonly severity: Exclude<HealthSeverity, 'healthy'>
  readonly summary: string
}

export interface BackgroundFailureDigest {
  readonly fingerprint: string
  readonly severity: Exclude<HealthSeverity, 'healthy'>
  readonly items: readonly BackgroundFailureDigestItem[]
  readonly text: string
  readonly generatedAt: number
}

function metricNumber(metrics: Readonly<Record<string, unknown>>, key: string): number {
  const value = metrics[key]
  return typeof value === 'number' && Number.isFinite(value) ? value : 0
}

function metricBool(metrics: Readonly<Record<string, unknown>>, key: string): boolean {
  return metrics[key] === true
}

function metricString(metrics: Readonly<Record<string, unknown>>, key: string): string {
  const value = metrics[key]
  return typeof value === 'string' ? value : ''
}

/**
 * Summarize actionable recurring background failures (such as `circuit-open`, `dreaming`
 * scheduler unavailability, memory-learning failures, or actionable delivery dead-letters)
 * into a single fingerprinted Chinese digest for bounded periodic owner reporting.
 *
 * Returns `undefined` when no actionable background failure is present.
 */
export function buildBackgroundFailureDigest(
  report: AssistantHealthReport,
): BackgroundFailureDigest | undefined {
  const items: BackgroundFailureDigestItem[] = []

  for (const provider of report.providers) {
    if (provider.status === 'missing') continue
    const m = provider.metrics

    if (provider.status === 'error') {
      items.push(Object.freeze({
        providerId: provider.id,
        code: 'provider-health-error',
        severity: 'unhealthy',
        summary: `${provider.id} 健康探针读取失败`,
      }))
      continue
    }

    switch (provider.id) {
      case 'assistantAutomations': {
        const openCircuits = metricNumber(m, 'openCircuits')
        const deadLetterEvals = metricNumber(m, 'deadLetterEvaluations')
        const pendingAlerts = metricNumber(m, 'pendingIncidentAlerts')
        if (openCircuits > 0) {
          items.push(Object.freeze({
            providerId: provider.id,
            code: 'circuit-open',
            severity: 'unhealthy',
            summary: `自动化调度存在 ${openCircuits} 个连续失败熔断（circuit-open）`,
          }))
        }
        if (deadLetterEvals > 0) {
          items.push(Object.freeze({
            providerId: provider.id,
            code: 'dead-letter-evaluations',
            severity: 'degraded',
            summary: `自动化评估存在 ${deadLetterEvals} 条死信记录`,
          }))
        }
        if (pendingAlerts > 0) {
          items.push(Object.freeze({
            providerId: provider.id,
            code: 'pending-incident-alerts',
            severity: 'degraded',
            summary: `自动化有 ${pendingAlerts} 条待处理故障告警`,
          }))
        }
        break
      }
      case 'assistantProactive': {
        const readiness = metricString(m, 'readiness')
        const consecutiveFailures = metricNumber(m, 'consecutiveFailures')
        const budgetExhausted = metricBool(m, 'budgetExhausted')
        if (readiness === 'degraded' || consecutiveFailures >= 3) {
          items.push(Object.freeze({
            providerId: provider.id,
            code: budgetExhausted ? 'proactive-budget-exhausted' : 'proactive-circuit-open',
            severity: 'degraded',
            summary: budgetExhausted
              ? '主动评估额度耗尽，后台评估已降级'
              : `主动评估连续失败降级/熔断（连续 ${consecutiveFailures} 次）`,
          }))
        }
        break
      }
      case 'assistantDreaming': {
        const enabled = metricBool(m, 'enabled')
        const scheduler = metricString(m, 'scheduler')
        if (enabled && scheduler === 'unavailable') {
          items.push(Object.freeze({
            providerId: provider.id,
            code: 'dreaming-scheduler-unavailable',
            severity: 'degraded',
            summary: '后台做梦/联想反思调度器（dreaming）不可用',
          }))
        }
        break
      }
      case 'assistantMemoryLearning': {
        const enabled = metricBool(m, 'enabled')
        const hasError = metricBool(m, 'hasError')
        const failed = metricNumber(m, 'failed')
        if (enabled && (hasError || failed >= 3)) {
          items.push(Object.freeze({
            providerId: provider.id,
            code: 'memory-learning-failed',
            severity: 'degraded',
            summary: `记忆提炼后台异常（失败 ${failed} 项）`,
          }))
        }
        break
      }
      case 'assistantDelivery': {
        const deadInbox = metricNumber(m, 'actionableDeadLetterInbox')
        const deadOutbox = metricNumber(m, 'actionableDeadLetterOutbox')
        if (deadInbox > 0 || deadOutbox > 0) {
          items.push(Object.freeze({
            providerId: provider.id,
            code: 'delivery-actionable-dead-letter',
            severity: 'degraded',
            summary: `消息投递存在待处理死信（入站 ${deadInbox} / 出站 ${deadOutbox}）`,
          }))
        }
        break
      }
      default:
        break
    }
  }

  if (items.length === 0) return undefined

  const severity: Exclude<HealthSeverity, 'healthy'> = items.some(item => item.severity === 'unhealthy')
    ? 'unhealthy'
    : 'degraded'
  const fingerprintSource = items
    .map(item => `${item.providerId}:${item.code}`)
    .sort()
    .join('|')
  const fingerprint = createHash('sha256').update(fingerprintSource, 'utf8').digest('hex').slice(0, 16)
  const text = [
    `后台巡检发现 ${items.length} 项持续异常（已按冷却周期合并汇总）：`,
    ...items.map(item => `- ${item.summary}`),
    '如需排查详情，可发送 /status 或让我查看对应后台日志。',
  ].join('\n')

  return Object.freeze({
    fingerprint,
    severity,
    items: Object.freeze(items),
    text,
    generatedAt: report.generatedAt,
  })
}
