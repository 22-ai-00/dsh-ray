import { Context, Service } from '@deepseek-ai/cordis'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import type { TaskAcceptanceContract } from '@dsh-ray/task-acceptance-contract'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import type { AcceptanceHandle, AcceptedExecution, TaskAcceptanceProducer, TaskAcceptanceRegistration } from '../src/host.ts'
import { createVerifierAuthorities } from '../src/drivers.ts'
import { AssistantVerifierService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

class DeliveryProducer extends Service implements TaskAcceptanceProducer {
  registration: TaskAcceptanceRegistration | undefined
  private readonly generation = crypto.randomUUID()
  private readonly proofs = new Map<string, AcceptedExecution>()
  constructor(ctx: Context) { super(ctx, 'assistantDelivery' as never) }
  trustedAcceptanceProducerGeneration() { return this.generation }
  registerTaskAcceptanceSink(registration: TaskAcceptanceRegistration) {
    this.registration = registration
    return () => { if (this.registration === registration) this.registration = undefined }
  }
  async inspectAcceptedArtifactSource() { return null }
  async inspectAcceptedExecution(contract: TaskAcceptanceContract) {
    return this.proofs.get(contract.id) ?? null
  }
  getPrincipalByRecordId(id: string) {
    return id === 'owner-1'
      ? { id: 'owner-1', version: 1, role: 'owner', status: 'active' }
      : undefined
  }
  complete(handle: AcceptanceHandle, ref: string) {
    this.proofs.set(handle.contractId, {
      ...handle,
      dispatchedAt: Date.now(),
      completedAt: Date.now(),
      status: 'succeeded',
      quiescent: true,
      executionRef: ref,
    })
  }
}

describe('assistant-verifier Ray growth telemetry', () => {
  test('emits verified-pass, persistent-gap, and newly-regressed on verified objective outcomes', async () => {
    const root = await mkdtemp(join(tmpdir(), 'verifier-growth-'))
    roots.push(root)
    const workspace = join(root, 'ws')
    await mkdir(workspace, { recursive: true })
    await writeFile(join(workspace, 'check.txt'), 'VERIFIED_PASS\n')

    const ctx = new Context()
    contexts.push(ctx)
    const producer = new DeliveryProducer(ctx)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: join(root, 'ray-home'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    const docAuth = {
      kind: 'document' as const,
      id: 'doc-auth',
      sources: [{ id: 's1', url: 'https://example.org/doc' }],
      timeoutMs: 1_000,
      maxResponseBytes: 1_024,
    }
    const [authority] = createVerifierAuthorities({ authorities: [docAuth] })
    const scope = { workspace, preset: 'standard' }
    const owner = { principalRecordId: 'owner-1', principalVersion: 1 }

    await ctx.plugin(AssistantVerifierService, {
      databasePath: join(root, 'verifier.sqlite'),
      tickIntervalMs: 0,
      requireAcceptance: false,
      authorities: [docAuth],
      profiles: [
        {
          id: 'prof-1',
          version: 1,
          scope,
          owner,
          taskKind: 'foreground-turn',
          objective: 'verify-telemetry-pass-and-regress',
          validityMs: 60_000,
          bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
          criteria: [{
            id: 'c1',
            kind: 'document-citations',
            authority: { id: 'doc-auth', digest: authority!.digest },
            artifactPath: 'check.txt',
            requiredText: ['VERIFIED_PASS'],
            quotes: [],
          }],
        },
        {
          id: 'prof-gap',
          version: 1,
          scope,
          owner,
          taskKind: 'foreground-turn',
          objective: 'verify-telemetry-persistent-gap',
          validityMs: 60_000,
          bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
          criteria: [{
            id: 'c2',
            kind: 'document-citations',
            authority: { id: 'doc-auth', digest: authority!.digest },
            artifactPath: 'check.txt',
            requiredText: ['MISSING_MARKER'],
            quotes: [],
          }],
        },
      ],
    })
    const verifier = ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

    // 1. Two consecutive failures on prof-gap -> persistent-gap on repeated failure
    const hGap1 = producer.registration!.prepare({
      scope,
      owner,
      task: { kind: 'foreground-turn', ref: 't-gap-1' },
      objective: 'verify-telemetry-persistent-gap',
    })!
    producer.complete(hGap1, 't-gap-1')
    await producer.registration!.completed(hGap1)
    await verifier.tick()

    const hGap2 = producer.registration!.prepare({
      scope,
      owner,
      task: { kind: 'foreground-turn', ref: 't-gap-2' },
      objective: 'verify-telemetry-persistent-gap',
    })!
    producer.complete(hGap2, 't-gap-2')
    await producer.registration!.completed(hGap2)
    await verifier.tick()

    // 2. Pass on prof-1 -> verified-pass
    const hPass = producer.registration!.prepare({
      scope,
      owner,
      task: { kind: 'foreground-turn', ref: 't-pass-1' },
      objective: 'verify-telemetry-pass-and-regress',
    })!
    producer.complete(hPass, 't-pass-1')
    await producer.registration!.completed(hPass)
    await verifier.tick()

    // 3. Regression on prof-1 -> newly-regressed
    await writeFile(join(workspace, 'check.txt'), 'BROKEN\n')
    const hReg = producer.registration!.prepare({
      scope,
      owner,
      task: { kind: 'foreground-turn', ref: 't-reg-1' },
      objective: 'verify-telemetry-pass-and-regress',
    })!
    producer.complete(hReg, 't-reg-1')
    await producer.registration!.completed(hReg)
    await verifier.tick()

    const report = ctx.assistantPolicy.raySelf!.growthReport()
    expect(report.ownerService.verifiedPassCount).toBe(1)
    expect(report.ownerService.newlyRegressedCount).toBe(1)
    expect(report.ownerService.persistentGapCount).toBe(1)
  })

  test('does not increment owner telemetry when delivery has only linked guest bindings (ownerIds.size === 0)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'verifier-growth-linked-'))
    roots.push(root)
    const workspace = join(root, 'ws')
    await mkdir(workspace, { recursive: true })
    await writeFile(join(workspace, 'check.txt'), 'VERIFIED_PASS\n')

    const ctx = new Context()
    contexts.push(ctx)
    class LinkedOnlyDeliveryProducer extends DeliveryProducer {
      listActiveOwnerRouteScopes() { return [] }
      listActiveOwnerBindingScopes() { return [] }
      hasAnyBindings() { return true }
      override getPrincipalByRecordId(id: string) {
        return id === 'linked-guest-1'
          ? { id: 'linked-guest-1', version: 1, role: 'linked', status: 'active' }
          : undefined
      }
    }
    const producer = new LinkedOnlyDeliveryProducer(ctx)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: join(root, 'ray-home'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    const docAuth = {
      kind: 'document' as const,
      id: 'doc-auth',
      sources: [{ id: 's1', url: 'https://example.org/doc' }],
      timeoutMs: 1_000,
      maxResponseBytes: 1_024,
    }
    const [authority] = createVerifierAuthorities({ authorities: [docAuth] })
    const scope = { workspace, preset: 'standard' }
    const linkedGuest = { principalRecordId: 'linked-guest-1', principalVersion: 1 }

    await ctx.plugin(AssistantVerifierService, {
      databasePath: join(root, 'verifier.sqlite'),
      tickIntervalMs: 0,
      requireAcceptance: false,
      authorities: [docAuth],
      profiles: [
        {
          id: 'prof-linked-pass',
          version: 1,
          scope,
          owner: linkedGuest,
          taskKind: 'foreground-turn',
          objective: 'linked-guest-pass-check',
          validityMs: 60_000,
          bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
          criteria: [{
            id: 'c1',
            kind: 'document-citations',
            authority: { id: 'doc-auth', digest: authority!.digest },
            artifactPath: 'check.txt',
            requiredText: ['VERIFIED_PASS'],
            quotes: [],
          }],
        },
        {
          id: 'prof-linked-gap',
          version: 1,
          scope,
          owner: linkedGuest,
          taskKind: 'foreground-turn',
          objective: 'linked-guest-gap-check',
          validityMs: 60_000,
          bounds: { maxDurationMs: 1_000, maxEvidenceBytes: 4_096 },
          criteria: [{
            id: 'c2',
            kind: 'document-citations',
            authority: { id: 'doc-auth', digest: authority!.digest },
            artifactPath: 'check.txt',
            requiredText: ['MISSING_MARKER'],
            quotes: [],
          }],
        },
      ],
    })
    const verifier = ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

    const hPass = producer.registration!.prepare({
      scope,
      owner: linkedGuest,
      task: { kind: 'foreground-turn', ref: 't-linked-pass' },
      objective: 'linked-guest-pass-check',
    })!
    producer.complete(hPass, 't-linked-pass')
    await producer.registration!.completed(hPass)
    await verifier.tick()

    await writeFile(join(workspace, 'check.txt'), 'BROKEN\n')
    const hReg = producer.registration!.prepare({
      scope,
      owner: linkedGuest,
      task: { kind: 'foreground-turn', ref: 't-linked-reg' },
      objective: 'linked-guest-pass-check',
    })!
    producer.complete(hReg, 't-linked-reg')
    await producer.registration!.completed(hReg)
    await verifier.tick()

    for (const ref of ['t-linked-gap-1', 't-linked-gap-2']) {
      const hGap = producer.registration!.prepare({
        scope,
        owner: linkedGuest,
        task: { kind: 'foreground-turn', ref },
        objective: 'linked-guest-gap-check',
      })!
      producer.complete(hGap, ref)
      await producer.registration!.completed(hGap)
      await verifier.tick()
    }

    const report = ctx.assistantPolicy.raySelf!.growthReport()
    expect(report.ownerService.verifiedPassCount).toBe(0)
    expect(report.ownerService.newlyRegressedCount).toBe(0)
    expect(report.ownerService.persistentGapCount).toBe(0)
  })
})
