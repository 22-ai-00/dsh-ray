import { describe, expect, it } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { createUserMessage, MessageId } from '@deepseek-ai/dsh-llm'
import SystemPrompt, { renderPrompt } from '../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-system-prompt/lib/index.js'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { SessionProjectionRegistry } from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtempSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import { runPromptBaselineProbe } from './helpers/prompt-baseline-probe.ts'
import { resolveRayTmpBase } from './e2e-ray/helpers/workspace.ts'

describe('FH2 prompt & cache offload + continuity baseline', () => {
  it('measures pre-FH2 vs post-FH2 Turn-1 footprint and enforces prefix invariance, stable base runtime-context, bounded status meter, and auto-recall', async () => {
    const report = await runPromptBaselineProbe({ targetToolCount: 116 })
    console.info('[FH2_PROBE_REPORT]', JSON.stringify(report))

    // Reproduces the ~116-tool / ~85 KiB / ~21k-token Turn-1 footprint
    expect(report.toolCount).toBe(116)
    expect(report.preFh2.turn1TotalWireBytes).toBeGreaterThan(75_000)
    expect(report.preFh2.turn1EstimatedTokens).toBeGreaterThan(18_000)

    // Offload reductions: volatile blocks moved out of runtime-context & ray:self-state slimmed
    expect(report.postFh2.runtimeContextBaseBytes).toBeLessThan(report.preFh2.runtimeContextBytes)
    expect(report.runtimeContextSectionBreakdown['ray:episodic-recall']).toBeUndefined()
    expect(report.runtimeContextSectionBreakdown['ray:worker-tickets']).toBeUndefined()
    expect(report.runtimeContextSectionBreakdown['ray:proactive-mentions']).toBeUndefined()
    expect(report.runtimeContextSectionBreakdown['ray:self-state']).toBeGreaterThan(0)
    expect(report.runtimeContextSectionBreakdown['ray:self-state']!).toBeLessThan(
      report.preFh2.volatileSectionBytes.selfStateFull,
    )

    // Turn 1 -> Turn 2 (identical query): base runtime-context stays byte-identical & emits only 1 snapshot
    expect(report.runtimeContextSnapshotsCount).toBe(1)
    expect(report.runtimeContextBaseBytesStable).toBe(true)
    expect(report.runtimeContextBaseBytesTurn1).toBeGreaterThan(0)
    expect(report.runtimeContextBaseBytesTurn2).toBe(report.runtimeContextBaseBytesTurn1)
    expect(report.assistantAssociationIncluded).toBe(true)
    expect(report.assistantAssociationStable).toBe(true)

    // Turn 3 (/model switch): system/message node 0 prefix up to ray:model-identity-tail is byte-for-byte identical
    expect(report.systemPrefixIdenticalOnModelSwitch).toBe(true)
    expect(report.systemTailTurn1).toBe('Current runtime model: ray-fast.')
    expect(report.systemTailTurn3).toBe('Current runtime model: ray-pro-next.')

    // Turn 4 (multi-step tool loop): at most 1 non-empty status meter line <= 40 tokens, node 0 untouched, traex drops tombstones
    expect(report.statusMeterCountInSurface).toBe(1)
    expect(report.statusMeterMaxTokens).toBeGreaterThan(0)
    expect(report.statusMeterMaxTokens).toBeLessThanOrEqual(40)
    expect(report.statusMeterLine).toMatch(/^\[status ctx=(?:\d+%|n\/a) free=\d+t elapsed=\d+[smh]\]$/u)
    expect(report.node0UntouchedAfterMultiStep).toBe(true)
    expect(report.traexDropsEmptyStatusTombstones).toBe(true)

    // Separate-channel continuity (auto-recall + pending worker narration + natural mention) preserved
    expect(report.turn1RecalledReefAndPort).toBe(true)
    expect(report.separateChannelBytes.rayEpisodic).toBeGreaterThan(0)
    expect(report.separateChannelBytes.rayWorker).toBeGreaterThan(0)
    expect(report.separateChannelBytes.assistantProactive).toBeGreaterThan(0)
    expect(report.separateChannelBytes.rayStatusMeter).toBeGreaterThan(0)
  }, 30_000)

  it('scopes {{model}} tail relocation strictly to Ray-owned sessions and never sets complete: true', async () => {
    const tmpRoot = mkdtempSync(join(await resolveRayTmpBase(), 'fh2-scope-'))
    const ctx = new Context()
    try {
      await ctx.plugin(MemorySessionDataService)
      await ctx.plugin(SessionProjectionRegistry)
      const sp = new SystemPrompt(ctx, SystemPrompt.Config({
        personaPrefix: 'You are a coding agent powered by the {{model}} model.',
      }))
      sp.variable('model', (arg: unknown) => {
        const rec = arg as { modelSelection?: { model?: string } } | undefined
        return rec?.modelSelection?.model
      })
      ctx.provide('sessions' as never, {
        list: () => [],
        get: () => undefined,
        flush: async () => true,
      } as never)
      await ctx.plugin(AssistantPolicyService, {
        databasePath: join(tmpRoot, 'policy.sqlite'),
        rayHome: join(tmpRoot, 'ray-home'),
        proposalMaintenanceIntervalMs: 0,
      })
      await ctx.assistantPolicy.raySelf!.whenReady()
      ctx.assistantPolicy.raySelf!.setSessionRole('ray-owned-1', 'front-consciousness')

      const raySession = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
        header: {
          version: SESSION_FORMAT_VERSION,
          id: SessionId('ray-owned-1'),
          createdAt: 1,
          cwd: tmpRoot,
          agentPreset: 'standard',
          isSeeded: false,
        },
        events: [],
        inheritedEventCount: SessionLogOffset(0),
        eventState: 'detached',
      }), { mode: 'create' })
      const nonRaySession = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
        header: {
          version: SESSION_FORMAT_VERSION,
          id: SessionId('non-ray-1'),
          createdAt: 1,
          cwd: tmpRoot,
          agentPreset: 'standard',
          isSeeded: false,
        },
        events: [],
        inheritedEventCount: SessionLogOffset(0),
        eventState: 'detached',
      }), { mode: 'create' })

      const rayAssembly = await ctx.systemPrompt.assemble({
        scope: { id: raySession.id, session: raySession } as never,
        agent: { id: raySession.id, session: raySession } as never,
        modelSelection: { provider: 'mock', model: 'm-alpha' },
      } as never)
      expect(rayAssembly.sections.some(s => s.name === 'ray:self-persona')).toBe(true)
      expect(rayAssembly.sections.at(-1)?.name).toBe('ray:model-identity-tail')
      const rayRendered = renderPrompt(rayAssembly)
      expect(rayRendered).toContain('You are a coding agent.')
      expect(rayRendered).not.toContain('powered by the m-alpha model')
      expect(rayRendered.endsWith('Current runtime model: m-alpha.')).toBe(true)

      const nonRayAssembly = await ctx.systemPrompt.assemble({
        scope: { id: nonRaySession.id, session: nonRaySession } as never,
        agent: { id: nonRaySession.id, session: nonRaySession } as never,
        modelSelection: { provider: 'mock', model: 'm-alpha' },
      } as never)
      expect(nonRayAssembly.sections.some(s => s.name === 'ray:model-identity-tail')).toBe(false)
      expect(renderPrompt(nonRayAssembly)).toContain('You are a coding agent powered by the m-alpha model.')

      // Verify ray-status-meter never mutates node 0 even if pre-step runs with node 0
      raySession.append('system/message', {
        turn: 1,
        step: 1,
        message: { id: MessageId('sys-0'), role: 'system', source: { kind: 'system-prompt' }, content: [{ type: 'text', text: rayRendered }] },
      }, { surfaceOp: 'append' })
      const userMsg = createUserMessage({ content: [{ type: 'text', text: 'hi' }], source: { kind: 'user' } })
      const decision = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<{
        messages: Array<{ source?: { kind?: string }; content: Array<{ type: string; text?: string }> }>
      }>)(
        'agent/pre-step',
        {
          agent: { id: raySession.id, session: raySession, options: { provider: 'mock', model: 'm-alpha' } },
          messages: [userMsg],
          turn: 1,
          step: 1,
          signal: new AbortController().signal,
          modelSelection: { provider: 'mock', model: 'm-alpha' },
        },
        () => ({ kind: 'enter', messages: [userMsg] }),
      )
      expect(decision.messages.at(-1)?.source?.kind).toBe('ray-status-meter')
      expect(raySession.eventAt(raySession.surface.nodes[0]!)?.type).toBe('system/message')
    } finally {
      await ctx.fiber.dispose()
      rmSync(tmpRoot, { recursive: true, force: true })
    }
  })
})
