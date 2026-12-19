import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createUserMessage, type UserMessage } from '@deepseek-ai/dsh-llm'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import SessionProjections from '@deepseek-ai/dsh-session-projection'
import SessionStore, { Session } from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import TokenMeter from '@deepseek-ai/dsh-token-meter'
import Tools from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { PersonalMemoryService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function makeMockAgent(
  id: string,
  workspace: string,
  toolNames: readonly string[],
) {
  const sid = SessionId(id)
  const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id: sid,
      createdAt: 1,
      isSeeded: false,
      cwd: workspace,
      agentPreset: 'standard',
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })

  const agentCtx = Object.assign(new Context(), {
    tools: {
      getAll: () => toolNames.map(name => ({ name })),
    },
  })

  const agent: Agent = {
    id: sid,
    options: { provider: 'mock', model: 'ray-fast' },
    session,
    inbox: createInboxStub(),
    ctx: agentCtx as unknown as Agent['ctx'],
    status: 'idle',
    model: { current: () => ({ provider: 'mock', model: 'ray-fast' }), select: () => {} },
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
  return { session, agent }
}

async function createMemoryStack(root: string) {
  const ctx = new Context()
  contexts.push(ctx)
  await ctx.plugin(SessionProjections)
  await ctx.plugin(SessionStore)
  await ctx.plugin(SystemPrompt)
  await ctx.plugin(TokenMeter)
  await ctx.plugin(Tools)
  await ctx.plugin(NativeToolRegistry)
  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    rayHome: join(root, 'ray-home'),
    toolDefaultEffect: 'allow',
    proposalMaintenanceIntervalMs: 0,
  })
  await ctx.assistantPolicy.raySelf!.whenReady()
  await ctx.plugin(PersonalMemoryService, {
    databasePath: join(root, 'memory.sqlite'),
    approvalMode: 'autonomous',
  })
  return ctx
}

describe('Slice 1: fast-lane front skill-catalog slimming', () => {
  test('folds >4KB skill-catalog messages (both incoming and on-surface) on fast-lane front sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-fast-front-'))
    roots.push(root)
    const ctx = await createMemoryStack(root)
    const { agent, session } = makeMockAgent('front-fast-lane-1', root, [
      'ticket_dispatch',
      'ticket_list',
      'ticket_followup',
      'ticket_cancel',
      'episode_recall',
      'read',
    ])

    const hugeCatalogText = `Available skills:\n${Array.from({ length: 120 }, (_, i) => `- skill_${i}: ${'x'.repeat(40)}`).join('\n')}`
    expect(Buffer.byteLength(hugeCatalogText, 'utf8')).toBeGreaterThan(4_096)

    // Pre-existing oversized skill-catalog node already on surface
    const surfaceCatalogMsg = createUserMessage({
      content: [{ type: 'text', text: hugeCatalogText }],
      source: { kind: 'skill-catalog', form: 'catalog' } as never,
    })
    ;(session as unknown as { append(type: string, data: unknown, opts?: unknown): void }).append(
      'user/message',
      surfaceCatalogMsg,
      { surfaceOp: 'append' },
    )

    // Incoming oversized skill-catalog message in pre-step batch
    const incomingCatalogMsg = createUserMessage({
      content: [{ type: 'text', text: hugeCatalogText }],
      source: { kind: 'skill-catalog', form: 'catalog' } as never,
    })
    const userMsg = createUserMessage({
      content: [{ type: 'text', text: 'hi' }],
      source: { kind: 'user' },
    })

    const decision = await ctx.waterfall('agent/pre-step', {
      agent,
      messages: [incomingCatalogMsg, userMsg],
      turn: 1,
      step: 1,
      signal: new AbortController().signal,
      modelSelection: { provider: 'mock', model: 'ray-fast' },
    }, async () => ({
      kind: 'enter' as const,
      messages: [incomingCatalogMsg, userMsg] as UserMessage[],
    }))

    expect(decision.kind).toBe('enter')
    if (decision.kind === 'enter') {
      const cat = decision.messages.find(m => (m.source as { kind?: unknown })?.kind === 'skill-catalog')
      expect(cat).toBeDefined()
      const text = cat!.content
        .filter((b): b is { type: 'text'; text: string } => b.type === 'text')
        .map(b => b.text)
        .join('')
      expect(Buffer.byteLength(text, 'utf8')).toBeLessThan(300)
      expect(text).toContain('ticket_dispatch')
    }

    // Surface skill-catalog node was also folded in place
    const surfaceTexts = session.surface.nodes
      .map(seq => session.eventAt(seq))
      .filter(ev => ev?.type === 'user/message' && (ev.data.source as { kind?: unknown })?.kind === 'skill-catalog')
      .map(ev => (ev!.data as UserMessage).content
        .filter((b): b is { type: 'text'; text: string } => b.type === 'text')
        .map(b => b.text)
        .join(''))
    expect(surfaceTexts.length).toBeGreaterThan(0)
    for (const t of surfaceTexts) {
      expect(Buffer.byteLength(t, 'utf8')).toBeLessThan(300)
      expect(t).toContain('ticket_dispatch')
    }
  })

  test('preserves full >4KB skill-catalog on Worker sessions and non-fast-lane sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-worker-catalog-'))
    roots.push(root)
    const ctx = await createMemoryStack(root)

    const hugeCatalogText = `Available skills:\n${Array.from({ length: 120 }, (_, i) => `- skill_${i}: ${'y'.repeat(40)}`).join('\n')}`
    const makeCatalog = () => createUserMessage({
      content: [{ type: 'text', text: hugeCatalogText }],
      source: { kind: 'skill-catalog', form: 'catalog' } as never,
    })

    // 1. Worker session (has bash + ticket_handback)
    const worker = makeMockAgent('worker-session-1', root, ['bash', 'edit', 'write', 'ticket_handback'])
    const workerCatalog = makeCatalog()
    const workerDecision = await ctx.waterfall('agent/pre-step', {
      agent: worker.agent,
      messages: [workerCatalog],
      turn: 1,
      step: 1,
      signal: new AbortController().signal,
      modelSelection: { provider: 'mock', model: 'ray-worker' },
    }, async () => ({ kind: 'enter' as const, messages: [workerCatalog] as UserMessage[] }))
    expect(workerDecision.kind).toBe('enter')
    if (workerDecision.kind === 'enter') {
      const text = workerDecision.messages
        .find(m => (m.source as { kind?: unknown })?.kind === 'skill-catalog')!
        .content.filter((b): b is { type: 'text'; text: string } => b.type === 'text')
        .map(b => b.text)
        .join('')
      expect(text).toBe(hugeCatalogText)
    }

    // 2. Non-fast-lane session (no ticket_dispatch)
    const ordinary = makeMockAgent('ordinary-session-1', root, ['read', 'grep'])
    const ordinaryCatalog = makeCatalog()
    const ordinaryDecision = await ctx.waterfall('agent/pre-step', {
      agent: ordinary.agent,
      messages: [ordinaryCatalog],
      turn: 1,
      step: 1,
      signal: new AbortController().signal,
      modelSelection: { provider: 'mock', model: 'ray-fast' },
    }, async () => ({ kind: 'enter' as const, messages: [ordinaryCatalog] as UserMessage[] }))
    expect(ordinaryDecision.kind).toBe('enter')
    if (ordinaryDecision.kind === 'enter') {
      const text = ordinaryDecision.messages
        .find(m => (m.source as { kind?: unknown })?.kind === 'skill-catalog')!
        .content.filter((b): b is { type: 'text'; text: string } => b.type === 'text')
        .map(b => b.text)
        .join('')
      expect(text).toBe(hugeCatalogText)
    }
  })
})
