import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import { type Agent } from '@deepseek-ai/dsh-agent'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { Session } from '@deepseek-ai/dsh-session-store'
import {
  AssistantPolicyService,
  type ApprovalDispatchRoute,
} from '@dsh-ray/assistant-policy'
import { afterEach, describe, expect, test, vi } from 'vitest'
import {
  PERSONAL_WIKI_APPROVAL_SOURCE,
  PersonalWikiError,
  PersonalWikiService,
} from '../src/service.ts'

const temporaryRoots: string[] = []

function agent(options: { cwd?: string; preset?: string } = {}): Agent {
  const id = SessionId(`wiki-approval-agent-${Math.random()}`)
  const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: 1,
      cwd: options.cwd ?? '/work/alpha',
      agentPreset: options.preset ?? 'primary',
      isSeeded: false,
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })
  return {
    id,
    options: {},
    session,
    inbox: createInboxStub(),
    ctx: new Context(),
    status: 'idle',
    model: { current: () => ({ provider: 'mock', model: 'mock' }), select: () => {} },
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

function mutation(title = 'Trusted route') {
  return {
    op: 'create' as const,
    input: {
      title,
      type: 'concept' as const,
      authority: 'curated' as const,
      status: 'active' as const,
      tags: ['approval'],
      aliases: [],
      sources: [{ uri: 'https://example.test/approval', sha256: 'a'.repeat(64) }],
      body: '# Trusted route\n\nApproval authority comes from Delivery.',
    },
  }
}

async function harness(
  route?: ApprovalDispatchRoute | false,
  approvalMode?: 'autonomous' | 'delivery-or-headless' | 'delivery-required',
) {
  const root = await mkdtemp(join(tmpdir(), 'personal-wiki-approval-bridge-'))
  temporaryRoots.push(root)
  const ctx = new Context()
  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    proposalMaintenanceIntervalMs: 0,
    rules: [{
      id: 'allow-wiki-proposal',
      effect: 'allow',
      subject: { kind: 'agent', id: 'primary', workspace: '/work/alpha' },
      actions: ['propose', 'read', 'search'],
      resource: { kind: 'wiki', id: '*' },
    }],
  })
  const prepareAgentApproval = vi.fn(() => {
    if (route === false || route === undefined) throw new Error('approval route unavailable')
    return route
  })
  if (route !== false) ctx.provide('assistantDelivery', { prepareAgentApproval })
  await ctx.plugin(PersonalWikiService, {
    vaultRoot: join(root, 'vault'),
    databasePath: join(root, 'wiki.sqlite'),
    defaultProposalTtlMs: 60_000,
    reconcileIntervalMs: 0,
    ...(approvalMode === undefined ? {} : { approvalMode }),
  })
  return { ctx, root, service: ctx.personalWiki, policy: ctx.assistantPolicy, prepareAgentApproval }
}

afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('personal wiki production approval bridge', () => {
  test('derives owner authority from the exact Agent binding and persists the exact dispatch', async () => {
    const route: ApprovalDispatchRoute = {
      routeVersion: 2,
      sourceId: PERSONAL_WIKI_APPROVAL_SOURCE,
      bindingId: 'binding-owner-dm',
      bindingVersion: 3,
      bindingGeneration: 2,
      workspace: '/work/alpha',
      principal: 'lark/main/tenant/owner',
      principalRecordId: 'principal-owner',
      principalVersion: 4,
    }
    const { ctx, service, policy, prepareAgentApproval } = await harness(route)

    const proposal = service.propose(agent(), {
      idempotencyKey: 'wiki:delivery-route',
      mutation: mutation(),
    })

    expect(prepareAgentApproval).toHaveBeenCalledWith(
      expect.objectContaining({ session: expect.anything() }),
      { sourceId: PERSONAL_WIKI_APPROVAL_SOURCE },
    )
    const dispatches = policy.listPendingApprovalDispatches()
    expect(dispatches).toHaveLength(1)
    expect(dispatches[0]).toMatchObject({
      proposalId: proposal.policyProposalId,
      sourceId: PERSONAL_WIKI_APPROVAL_SOURCE,
      bindingId: route.bindingId,
      workspace: route.workspace,
      principal: route.principal,
      requester: 'agent:primary',
      action: 'wiki.create',
      resource: { kind: 'wiki', id: proposal.write.pageId },
      summary: proposal.summary,
      diff: proposal.diff,
      expiresAt: proposal.expiresAt,
      proposalVersion: 1,
      state: 'pending',
    })
    expect(dispatches[0]?.diffHash).toBe(createHash('sha256').update(proposal.diff).digest('hex'))
    await ctx.fiber.restart()
  })

  test('rejects a model-forged principal and an inexact route workspace before Policy proposal creation', async () => {
    const exact: ApprovalDispatchRoute = {
      routeVersion: 2,
      sourceId: PERSONAL_WIKI_APPROVAL_SOURCE,
      bindingId: 'binding-owner-dm',
      bindingVersion: 3,
      bindingGeneration: 2,
      workspace: '/work/alpha',
      principal: 'lark/main/tenant/owner',
      principalRecordId: 'principal-owner',
      principalVersion: 4,
    }
    const first = await harness(exact)
    expect(() => first.service.propose(agent(), {
      idempotencyKey: 'wiki:forged-principal',
      principal: 'lark/main/tenant/attacker',
      mutation: mutation('Forged principal'),
    })).toThrowError(expect.objectContaining<Partial<PersonalWikiError>>({ code: 'unauthorized-principal' }))
    expect(first.policy.listPendingApprovalDispatches()).toEqual([])
    await first.ctx.fiber.restart()

    const second = await harness({ ...exact, workspace: '/work/other' })
    expect(() => second.service.propose(agent(), {
      idempotencyKey: 'wiki:wrong-workspace',
      mutation: mutation('Wrong workspace'),
    })).toThrowError(expect.objectContaining<Partial<PersonalWikiError>>({ code: 'missing-approval-route' }))
    expect(second.policy.listPendingApprovalDispatches()).toEqual([])
    await second.ctx.fiber.restart()
  })

  test('falls back to ray-self when autonomous without active route, and fails closed in strict modes', async () => {
    const autoNoDelivery = await harness(false)
    const headless = autoNoDelivery.service.propose(agent(), {
      idempotencyKey: 'wiki:headless',
      principal: 'owner:headless:primary',
      mutation: mutation('Headless'),
    })
    expect(headless.status).toBe('pending')
    expect(autoNoDelivery.policy.listPendingApprovalDispatches()).toEqual([])

    const autoRaySelf = autoNoDelivery.service.propose(agent(), {
      idempotencyKey: 'wiki:no-route',
      mutation: mutation('No route'),
    })
    expect(autoRaySelf.status).toBe('pending')
    expect(autoNoDelivery.policy.listPendingApprovalDispatches()).toEqual([])
    await autoNoDelivery.ctx.fiber.restart()

    const autoUnboundDelivery = await harness(undefined)
    const unboundFallback = autoUnboundDelivery.service.propose(agent(), {
      idempotencyKey: 'wiki:unbound-delivery',
      mutation: mutation('Unbound delivery'),
    })
    expect(unboundFallback.status).toBe('pending')
    await autoUnboundDelivery.ctx.fiber.restart()

    const headlessOnly = await harness(false, 'delivery-or-headless')
    expect(() => headlessOnly.service.propose(agent(), {
      idempotencyKey: 'wiki:headless-only-missing',
      mutation: mutation('Missing principal'),
    })).toThrowError(expect.objectContaining<Partial<PersonalWikiError>>({ code: 'missing-approval-route' }))
    await headlessOnly.ctx.fiber.restart()

    const strict = await harness(false, 'delivery-required')
    expect(() => strict.service.propose(agent(), {
      idempotencyKey: 'wiki:strict-missing',
      principal: 'owner:headless:primary',
      mutation: mutation('Strict no route'),
    })).toThrowError(expect.objectContaining<Partial<PersonalWikiError>>({ code: 'missing-approval-route' }))
    await strict.ctx.fiber.restart()
  })

  test('commitAutonomous validates active Delivery principal and falls back cleanly when unbound', async () => {
    const exact: ApprovalDispatchRoute = {
      routeVersion: 2,
      sourceId: PERSONAL_WIKI_APPROVAL_SOURCE,
      bindingId: 'binding-owner-dm',
      bindingVersion: 3,
      bindingGeneration: 2,
      workspace: '/work/alpha',
      principal: 'lark/main/tenant/owner',
      principalRecordId: 'principal-owner',
      principalVersion: 4,
    }
    const bound = await harness(exact)
    expect(() => bound.service.commitAutonomous(agent(), {
      idempotencyKey: 'wiki:auto-forged',
      principal: 'lark/main/tenant/attacker',
      mutation: mutation('Forged autonomous'),
    })).toThrowError(expect.objectContaining<Partial<PersonalWikiError>>({ code: 'unauthorized-principal' }))
    const boundCommit = bound.service.commitAutonomous(agent(), {
      idempotencyKey: 'wiki:auto-bound',
      mutation: mutation('Bound autonomous'),
    })
    expect(boundCommit.status).toBe('approved')
    expect(boundCommit.page?.metadata.title).toBe('Bound autonomous')
    await bound.ctx.fiber.restart()

    const unbound = await harness(undefined)
    const localCommit = unbound.service.commitAutonomous(agent(), {
      idempotencyKey: 'wiki:auto-local',
      principal: 'owner:local',
      mutation: mutation('Unbound local autonomous'),
    })
    expect(localCommit.status).toBe('approved')
    expect(unbound.service.read(agent(), { ref: localCommit.page!.metadata.id }).text).toContain('Approval authority')
    await unbound.ctx.fiber.restart()
  })

  test('replays cross-path commitAutonomous <-> propose idempotently under headless and bound Delivery without orphan Policy rows', async () => {
    const exact: ApprovalDispatchRoute = {
      routeVersion: 2,
      sourceId: PERSONAL_WIKI_APPROVAL_SOURCE,
      bindingId: 'binding-owner-dm',
      bindingVersion: 3,
      bindingGeneration: 2,
      workspace: '/work/alpha',
      principal: 'lark/main/tenant/owner',
      principalRecordId: 'principal-owner',
      principalVersion: 4,
    }

    for (const [label, route] of [['headless', false], ['bound', exact]] as const) {
      const first = await harness(route)
      const clean = agent()
      const tainted = agent()
      first.policy.setRuntimeContextTaint(String(tainted.session.id), 'web-fetch', true)

      const pendingFirst = first.service.propose(clean, {
        idempotencyKey: `wiki:cross:propose-then-auto:${label}`,
        mutation: mutation(`Propose first ${label}`),
      })
      expect(pendingFirst.status).toBe('pending')
      const replayAuto = first.service.commitAutonomous(clean, {
        idempotencyKey: `wiki:cross:propose-then-auto:${label}`,
        mutation: mutation(`Propose first ${label}`),
      })
      expect(replayAuto).toMatchObject({
        proposalId: pendingFirst.proposalId,
        status: 'pending',
        replayed: true,
      })
      expect(first.service.health().pendingProposals).toBe(1)

      const approvedFirst = first.service.commitAutonomous(clean, {
        idempotencyKey: `wiki:cross:auto-then-propose:${label}`,
        mutation: mutation(`Auto first ${label}`),
      })
      expect(approvedFirst.status).toBe('approved')
      expect(approvedFirst.replayed).toBe(false)

      const replayTainted = first.service.commitAutonomous(tainted, {
        idempotencyKey: `wiki:cross:auto-then-propose:${label}`,
        mutation: mutation(`Auto first ${label}`),
      })
      expect(replayTainted).toMatchObject({
        proposalId: approvedFirst.proposalId,
        policyProposalId: approvedFirst.policyProposalId,
        status: 'approved',
        replayed: true,
        page: { metadata: { id: approvedFirst.page!.metadata.id } },
      })
      const replayPropose = first.service.propose(clean, {
        idempotencyKey: `wiki:cross:auto-then-propose:${label}`,
        mutation: mutation(`Auto first ${label}`),
      })
      expect(replayPropose).toMatchObject({
        proposalId: approvedFirst.proposalId,
        policyProposalId: approvedFirst.policyProposalId,
        status: 'approved',
        replayed: true,
        page: { metadata: { id: approvedFirst.page!.metadata.id } },
      })

      const policyDb = new DatabaseSync(join(first.root, 'policy.sqlite'), { readOnly: true })
      const policyRows = policyDb.prepare('SELECT COUNT(*) AS count FROM approval_proposals').get() as { count: number }
      policyDb.close()
      expect(policyRows.count).toBe(1)
      const wikiDb = new DatabaseSync(join(first.root, 'wiki.sqlite'), { readOnly: true })
      const wikiRow = wikiDb.prepare('SELECT policy_proposal_id FROM wiki_proposals WHERE id = ?')
        .get(approvedFirst.proposalId) as { policy_proposal_id: string | null }
      wikiDb.close()
      expect(wikiRow.policy_proposal_id).toBeNull()

      await first.ctx.fiber.restart()
    }
  })
})
