import { Context, Service } from '@deepseek-ai/cordis'
import { describe, expect, it } from 'vitest'
import { uiSessionStatusOf } from '../src/client.ts'

/** Minimal stand-in for the `uiSession` service the chat reads session state from. */
class UiSessionFixture extends Service {
  constructor(ctx: Context) { super(ctx, 'uiSession') }
}

/** Minimal stand-in for the separate `uiSession.sessionStatus` service. */
class UiSessionStatusFixture extends Service {
  private readonly snapshot = new Map<string, Readonly<{ pendingInteraction?: unknown }>>()
  readonly getSnapshot = () => this.snapshot
  readonly subscribe = (_listener: () => void) => () => {}
  constructor(ctx: Context) { super(ctx, 'uiSession.sessionStatus') }
}

describe('owner console uiSession.sessionStatus lookup', () => {
  it('reads the separately provided status service without an inject declaration', async () => {
    const ctx = new Context()
    ctx.provide('remote' as never, {} as never)
    ctx.provide('slots' as never, {} as never)
    await ctx.plugin({
      name: 'ui-session-fixture',
      apply(ctx) {
        new UiSessionFixture(ctx)
        new UiSessionStatusFixture(ctx)
      },
    })

    // The pre-fix read (`ctx.get('uiSession').sessionStatus`) is governed by Cordis's
    // inject check because `uiSession.sessionStatus` is its own service name.
    let legacyReadError: string | undefined
    await ctx.plugin({
      name: 'legacy-status-reader',
      inject: ['remote', 'slots'],
      apply(ctx) {
        try {
          void (ctx.get('uiSession') as { sessionStatus?: unknown } | undefined)?.sessionStatus
        } catch (error) {
          legacyReadError = error instanceof Error ? error.message : String(error)
        }
      },
    })
    expect(legacyReadError).toContain('cannot get property "uiSession.sessionStatus" without inject')

    let status: ReturnType<typeof uiSessionStatusOf>
    await ctx.plugin({
      name: 'status-reader',
      inject: ['remote', 'slots'],
      apply(ctx) {
        status = uiSessionStatusOf(ctx)
      },
    })
    expect(status).toBeInstanceOf(UiSessionStatusFixture)
    expect(status?.getSnapshot()).toEqual(new Map())
    expect(typeof status?.subscribe(() => undefined)).toBe('function')
  })

  it('returns undefined when the separate session-status service is not provided', async () => {
    const ctx = new Context()
    await ctx.plugin({
      name: 'ui-session-fixture',
      apply(ctx) {
        new UiSessionFixture(ctx)
      },
    })
    expect(uiSessionStatusOf(ctx)).toBeUndefined()
  })
})
