import type { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { ToolCallId } from '@deepseek-ai/dsh-llm'
import type { ToolBatchResult, ToolCallParent, ToolExecutionResult, ToolStep, ToolsService } from '@deepseek-ai/dsh-tools'
import { ToolExecutionPipeline } from '@deepseek-ai/dsh-tools/pipeline'

/**
 * Direct call from plugin code is a one-call batch; an unlogged batch commits
 * no root events.
 */
export async function executeSingleTool(tools: ToolsService, input: {
  callId: ToolCallId
  name: string
  arguments: unknown
  signal: AbortSignal
  agent?: Agent
}): Promise<ToolBatchResult> {
  const batch = await tools.execute({
    calls: [{ type: 'tool-call', id: input.callId, name: input.name, arguments: JSON.stringify(input.arguments) }],
    signal: input.signal,
    ...(input.agent === undefined ? {} : { agent: input.agent }),
  })
  if (batch.results[0] === undefined) throw new Error('assistant-skills: tool batch returned no result')
  return batch
}

/**
 * Nested execution from inside an active tool handler uses ToolExecutionPipeline
 * directly (`prepare -> dispatch -> complete`) so `rootCallId`, `parent`,
 * and `toolStep` are preserved without committing top-level Session batch logs.
 */
export async function executeNestedTool(ctx: Context, input: {
  callId: ToolCallId
  rootCallId: ToolCallId
  parent: ToolCallParent
  toolStep?: ToolStep
  name: string
  arguments: unknown
  agent: Agent
  signal: AbortSignal
}): Promise<ToolExecutionResult> {
  const tools = ctx.get('tools')
  const pipeline = new ToolExecutionPipeline(ctx, {
    get: (name, scope, toolStep) => {
      const def = tools?.get(name, scope)
      return def !== undefined && (toolStep?.declares(def) ?? true) ? def : undefined
    },
  })
  const prepared = await pipeline.prepare({
    callId: input.callId,
    rootCallId: input.rootCallId,
    parent: input.parent,
    ...(input.toolStep === undefined ? {} : { toolStep: input.toolStep }),
    name: input.name,
    arguments: input.arguments,
    agent: input.agent,
    signal: input.signal,
  })
  const outcome = prepared.kind === 'dispatch'
    ? await pipeline.dispatch(prepared.exec)
    : prepared
  return await pipeline.complete(prepared.exec, outcome)
}
