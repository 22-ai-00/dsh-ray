import { describe, expect, test } from 'vitest'
import { evaluateWorkerCompletionRules, type WorkerCompletionJudgeInput } from '../src/worker-completion-judge.ts'

function baseInput(overrides: Partial<WorkerCompletionJudgeInput> = {}): WorkerCompletionJudgeInput {
  return {
    ticketId: 'ticket-1',
    title: 'Fix pagination bug',
    objective: 'Fix pagination bug and run unit tests',
    scopeSummary: 'src/pagination.ts',
    assistantText: '已完成分页修复并运行单元测试全部通过（12/12）。',
    turnEndKind: 'completed',
    events: [],
    verificationRound: 0,
    maxVerificationRounds: 2,
    usedTokens: 500,
    tokenBudget: 10_000,
    ...overrides,
  }
}

describe('independent worker completion judge (Body Kernel)', () => {
  test('returns done when substantive completion output has verified mutations and no unresolved errors', () => {
    const result = evaluateWorkerCompletionRules(baseInput({
      events: [
        { type: 'tool/call', data: { id: 'c1', name: 'edit' } },
        { type: 'tool/result', data: { callId: 'c1', name: 'edit', isError: false, content: [{ type: 'text', text: 'edited' }] } },
        { type: 'tool/call', data: { id: 'c2', name: 'bash' } },
        { type: 'tool/result', data: { callId: 'c2', name: 'bash', isError: false, content: [{ type: 'text', text: '12 passed' }] } },
      ],
    }))
    expect(result.verdict).toBe('done')
    expect(result.code).toBe('verified-complete')
    expect(result.evidence.hadMutationTool).toBe(true)
    expect(result.evidence.hadVerificationTool).toBe(true)
    expect(result.evidence.trailingToolErrors).toEqual([])
  })

  test('returns continue on empty result, placeholder promise, unverified mutation, unresolved tool error, and max-tokens truncation', () => {
    expect(evaluateWorkerCompletionRules(baseInput({ assistantText: '   ' }))).toMatchObject({
      verdict: 'continue',
      code: 'empty-result',
    })

    expect(evaluateWorkerCompletionRules(baseInput({
      assistantText: '好的，我马上去检查一下配置文件并帮你处理。',
    }))).toMatchObject({
      verdict: 'continue',
      code: 'placeholder-promise',
    })

    expect(evaluateWorkerCompletionRules(baseInput({
      events: [
        { type: 'tool/call', data: { id: 'c1', name: 'write' } },
        { type: 'tool/result', data: { callId: 'c1', name: 'write', isError: false, content: [{ type: 'text', text: 'ok' }] } },
      ],
    }))).toMatchObject({
      verdict: 'continue',
      code: 'unverified-mutation',
    })

    expect(evaluateWorkerCompletionRules(baseInput({
      assistantText: '我尝试执行了脚本，输出如下。',
      events: [
        { type: 'tool/call', data: { id: 'c1', name: 'bash' } },
        { type: 'tool/result', data: { callId: 'c1', name: 'bash', isError: true, content: [{ type: 'text', text: 'ENOENT: missing script' }] } },
      ],
    }))).toMatchObject({
      verdict: 'continue',
      code: 'unresolved-tool-error',
    })

    expect(evaluateWorkerCompletionRules(baseInput({
      turnEndKind: 'max-tokens',
      assistantText: '这是半截未说完的总结',
    }))).toMatchObject({
      verdict: 'continue',
      code: 'truncated-output',
    })
  })

  test('escalates continue to blocked when verification rounds or token budget are exhausted', () => {
    const exhaustedRounds = evaluateWorkerCompletionRules(baseInput({
      verificationRound: 2,
      maxVerificationRounds: 2,
      events: [
        { type: 'tool/call', data: { id: 'c1', name: 'edit' } },
        { type: 'tool/result', data: { callId: 'c1', name: 'edit', isError: false, content: [] } },
      ],
    }))
    expect(exhaustedRounds).toMatchObject({
      verdict: 'blocked',
      code: 'verification-rounds-exhausted',
    })

    const exhaustedBudget = evaluateWorkerCompletionRules(baseInput({
      verificationRound: 0,
      maxVerificationRounds: 2,
      usedTokens: 10_000,
      tokenBudget: 10_000,
      assistantText: '好的，我现在去检查。',
    }))
    expect(exhaustedBudget).toMatchObject({
      verdict: 'blocked',
      code: 'token-budget-exhausted',
    })
  })

  test('returns blocked immediately on policy/approval/auth denial or owner decision request', () => {
    const policyBlocked = evaluateWorkerCompletionRules(baseInput({
      events: [
        { type: 'tool/call', data: { id: 'c1', name: 'bash' } },
        { type: 'tool/result', data: { callId: 'c1', name: 'bash', isError: true, content: [{ type: 'text', text: 'policy-denied: external deploy requires approval' }] } },
      ],
    }))
    expect(policyBlocked).toMatchObject({
      verdict: 'blocked',
      code: 'policy-or-auth-blocker',
    })

    const ownerDecision = evaluateWorkerCompletionRules(baseInput({
      assistantText: '目前有两个发布分支，需要你的确认后再继续操作。',
    }))
    expect(ownerDecision).toMatchObject({
      verdict: 'blocked',
      code: 'owner-decision-required',
    })
  })
})
