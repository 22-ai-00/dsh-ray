import { Context } from '@deepseek-ai/cordis'
import { MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { SessionProjectionRegistry } from '@deepseek-ai/dsh-session-projection'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { AssistantDeliveryService, type OwnerRouteAuthority } from '@dsh-ray/assistant-delivery'
import { AssistantPolicyService, type PolicyRule } from '@dsh-ray/assistant-policy'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import {
  AssistantAssociationService,
  computeOwnerScopeKey,
  computePrincipalDigest,
  extractEntities,
  tokenizeAssociationText,
  type AssociationOwnerScope,
} from '../src/index.ts'

const cleanups: Array<() => Promise<void>> = []
afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) await fn()
})

describe('assistant-association web-learning proactive bridge', () => {
  test('bridges newly written S4 web-learning nodes into assistantProactive.rayIngestIdea with source="web-learning" and autoExplore=false', async () => {
    const root = await mkdtemp(join(tmpdir(), 'assoc-proactive-bridge-'))
    const workspace = join(root, 'ws')
    await mkdir(workspace, { recursive: true })
    const ctx = new Context()
    cleanups.push(async () => {
      await ctx.fiber.dispose()
      await rm(root, { recursive: true, force: true })
    })

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    const ownerPrincipal = { channel: 'lark', account: 'bot', tenant: 't1', user: 'ou_owner' }
    const ownerConv = { channel: 'lark', account: 'bot', tenant: 't1', kind: 'dm' as const, chat: 'chat_owner' }
    const ownerRoute: OwnerRouteAuthority = {
      id: 'route-owner-s4',
      conversation: ownerConv,
      principal: ownerPrincipal,
      workspace,
      agentPreset: 'primary',
      policyRef: 'owner-dm',
      minimumGeneration: 1,
    }
    const rules: PolicyRule[] = [
      { id: 'local-pair', effect: 'allow', subject: { kind: 'external', id: 'local:test' }, actions: ['pair.issue'], resource: { kind: 'message', id: '*' }, context: { initiators: ['foreground'] } },
      { id: 'owner-pair', effect: 'allow', subject: { kind: 'external', id: 'lark/bot/t1/ou_owner' }, actions: ['pair.confirm'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
      { id: 'bg-web', effect: 'allow', subject: { kind: 'background', id: 'assistant-association:web-learning', workspace, principal: 'lark/bot/t1/ou_owner' }, actions: ['web.learn'], resource: { kind: 'network', id: 'assistant-association:web-learning' }, context: { initiators: ['background'] } },
    ]
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'deny',
      rules,
    })
    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      ownerRoutes: [ownerRoute],
    })
    const delivery = ctx.get('assistantDelivery' as never) as unknown as AssistantDeliveryService
    const issued = delivery.issuePairing('test', ownerPrincipal)
    const confirmed = delivery.confirmPairing({ challengeId: issued.challenge.id, principal: ownerPrincipal, code: issued.code })
    const dStore = (delivery as unknown as {
      deliveryStore: { createBinding: (input: unknown) => unknown }
    }).deliveryStore
    dStore.createBinding({
      conversation: ownerConv,
      principal: ownerPrincipal,
      workspace,
      agentPreset: 'primary',
      sessionId: 'sess-proactive-bridge',
      policyRef: 'owner-dm',
    })

    const ingested: Array<Record<string, unknown>> = []
    ctx.provide('assistantProactive' as never, {
      rayIngestIdea: (input: Record<string, unknown>) => {
        ingested.push(input)
        return input
      },
    } as never)

    await ctx.plugin(AssistantAssociationService, {
      databasePath: join(root, 'assoc.sqlite'),
      webLearning: {
        enabled: true,
        isolationMode: 'in-process',
        allowedDomains: ['docs.example.com'],
        seedUrls: ['https://docs.example.com/docs?q={query}'],
        intervalMs: 0,
        idleMinMs: 0,
        cooldownMs: 3_600_000,
        maxInterestsPerRun: 1,
        maxRequestsPerRun: 1,
        maxPagesPerRun: 1,
        maxRequestsPerDay: 5,
        maxBytesPerDay: 2_000_000,
        nodeTtlMs: 3_600_000,
      },
    })
    const assoc = ctx.get('assistantAssociation' as never) as unknown as AssistantAssociationService
    const principalId = 'lark/bot/t1/ou_owner'
    const baseScope = {
      mode: 'delivery' as const,
      principalId,
      principalDigest: computePrincipalDigest(principalId),
      principalRecordId: confirmed.id,
      principalVersion: confirmed.version,
      workspace,
      agentPreset: 'primary',
      authorityId: ownerRoute.id,
    }
    const ownerScopeKey = computeOwnerScopeKey(baseScope)
    const scope: AssociationOwnerScope = { ...baseScope, ownerScopeKey }
    assoc.store!.upsertBatch({
      nodes: [{
        id: 'a:g-bridge-1',
        kind: 'goal',
        sourcePlugin: 'assistant-goals',
        sourceRef: 'goal:a:g-bridge-1',
        sourceVersion: 1,
        ownerScopeKey,
        ownerMode: scope.mode,
        principalDigest: scope.principalDigest,
        principalRecordId: scope.principalRecordId,
        principalVersion: scope.principalVersion,
        scopeMode: 'workspace',
        workspace,
        agentPreset: 'primary',
        trust: 'trusted',
        sensitivity: 'private',
        title: 'KernelAuditProbe',
        body: 'Study KernelAuditProbe internals.',
        entities: extractEntities('KernelAuditProbe\nStudy KernelAuditProbe internals.'),
        tokens: tokenizeAssociationText('KernelAuditProbe\nStudy KernelAuditProbe internals.'),
        status: 'active',
        createdAt: Date.now() - 10_000,
        updatedAt: Date.now() - 10_000,
      }],
      edges: [],
      derivedRefs: [],
    })
    await assoc.refreshIndex()

    const result = await assoc.runWebLearningNow(scope, {
      now: Date.now(),
      ignoreIdle: true,
      workerDeps: {
        lookup: async () => [{ address: '93.184.216.34', family: 4 }],
        fetcher: async () => new Response(
          '<html><head><title>KernelAuditProbe Guide</title></head><body>KernelAuditProbe guide details</body></html>',
          { status: 200, headers: { 'content-type': 'text/html' } },
        ),
      },
    })
    expect(result.nodesWritten).toBeGreaterThanOrEqual(1)
    expect(ingested.length).toBeGreaterThanOrEqual(1)
    expect(ingested[0]).toMatchObject({
      source: 'web-learning',
      autoExplore: false,
    })
  })
})
