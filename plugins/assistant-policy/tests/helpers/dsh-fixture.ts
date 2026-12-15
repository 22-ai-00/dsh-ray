import { Context } from '@deepseek-ai/cordis'
import { MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { SessionLogOffset, type SessionEvent, type SessionHeader, type SessionId } from '@deepseek-ai/dsh-session'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'

export function createDetachedTestSession(
  _id: SessionId,
  seed: readonly SessionEvent[] | undefined,
  header: SessionHeader,
): Session {
  const dataService = new MemorySessionDataService(new Context())
  void dataService.register({
    key: 'requestHeader',
    init: (): unknown => null,
    apply: (state, event) => (event.type === 'request/header' ? event.data.header : state),
  })
  const data = dataService.replayDecodedLog({
    header,
    events: seed ?? [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  })
  return Session.fromData(data, { mode: 'create' })
}

export async function mountSystemPromptDeps(ctx: Context): Promise<void> {
  if (!ctx.get('sessionData')) {
    await ctx.plugin(MemorySessionDataService)
  }
  if (!ctx.get('sessionProjections')) {
    await ctx.plugin(SessionProjectionRegistry)
  }
}
