import { describe, expect, test } from 'vitest'
import { compilePolicy, evaluatePolicy } from '../src/evaluator.ts'
import { RAY_BASELINE_RULES } from '../src/service.ts'
import type { PolicyRequest, PolicyRule } from '../src/types.ts'

const baseRequest: PolicyRequest = {
  subject: {
    kind: 'agent',
    id: 'assistant-primary',
    workspace: '/work/projects/alpha',
  },
  action: 'execute',
  resource: {
    kind: 'tool',
    id: 'bash',
  },
  context: {
    initiator: 'foreground',
  },
}

function decide(rules: readonly PolicyRule[], request: PolicyRequest = baseRequest) {
  return evaluatePolicy(compilePolicy(rules), request)
}

describe('assistant policy evaluator', () => {
  test('fails closed when no rule matches', () => {
    expect(decide([])).toEqual({
      effect: 'deny',
      reasonCode: 'default-deny',
      ruleId: undefined,
    })
  })

  test('matches exact subject, action, and resource fields', () => {
    const decision = decide([{
      id: 'allow-primary-bash',
      effect: 'allow',
      subject: {
        kind: 'agent',
        id: 'assistant-primary',
        workspace: '/work/projects/alpha',
      },
      actions: ['execute'],
      resource: { kind: 'tool', id: 'bash' },
    }])

    expect(decision).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'allow-primary-bash',
    })
  })

  test('supports bounded wildcard patterns', () => {
    const decision = decide([{
      id: 'allow-project-tools',
      effect: 'allow',
      subject: { kind: 'agent', id: 'assistant-*', workspace: '/work/projects/*' },
      actions: ['exec*'],
      resource: { kind: 'tool', id: '*' },
    }])

    expect(decision.effect).toBe('allow')
    expect(decision.ruleId).toBe('allow-project-tools')
  })

  test('gives any matching deny precedence over matching allows', () => {
    const decision = decide([
      {
        id: 'allow-project-tools',
        effect: 'allow',
        subject: { kind: 'agent', id: 'assistant-*', workspace: '/work/projects/*' },
        actions: ['execute'],
        resource: { kind: 'tool', id: '*' },
      },
      {
        id: 'deny-shell',
        effect: 'deny',
        actions: ['execute'],
        resource: { kind: 'tool', id: 'bash' },
      },
    ])

    expect(decision).toEqual({
      effect: 'deny',
      reasonCode: 'rule-deny',
      ruleId: 'deny-shell',
    })
  })

  test('matches foreground and background conditions explicitly', () => {
    const rules: PolicyRule[] = [{
      id: 'allow-foreground-read',
      effect: 'allow',
      actions: ['read'],
      resource: { kind: 'filesystem', id: '/work/projects/*' },
      context: { initiators: ['foreground'] },
    }]
    const foreground = {
      ...baseRequest,
      action: 'read',
      resource: { kind: 'filesystem' as const, id: '/work/projects/alpha/README.md' },
    }
    const background = {
      ...foreground,
      context: { initiator: 'background' as const },
    }

    expect(decide(rules, foreground).effect).toBe('allow')
    expect(decide(rules, background).reasonCode).toBe('default-deny')
  })

  test('keeps reversible preference authority separate from confirmed Memory writes', () => {
    const rules: PolicyRule[] = [{
      id: 'allow-local-preference-overlay',
      effect: 'allow',
      actions: ['activate'],
      resource: { kind: 'preference', id: '*' },
    }]
    const preference = {
      ...baseRequest,
      action: 'activate',
      resource: { kind: 'preference' as const, id: 'response.verbosity' },
    }
    const memory = {
      ...baseRequest,
      action: 'activate',
      resource: { kind: 'memory' as const, id: 'preference:response.verbosity' },
    }

    expect(decide(rules, preference).effect).toBe('allow')
    expect(decide(rules, memory).reasonCode).toBe('default-deny')
  })

  test('uses declaration order to break ties between matching deny rules', () => {
    const decision = decide([
      { id: 'first-deny', effect: 'deny', actions: ['execute'] },
      { id: 'second-deny', effect: 'deny', actions: ['execute'] },
    ])

    expect(decision.ruleId).toBe('first-deny')
  })

  test('carries a policy-owned hard-budget charge on an allow decision', () => {
    const decision = decide([{
      id: 'allow-budgeted-bash',
      effect: 'allow',
      actions: ['execute'],
      resource: { kind: 'tool', id: 'bash' },
      budget: { id: 'tool-calls', amount: 1 },
    }])

    expect(decision).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'allow-budgeted-bash',
      budget: { id: 'tool-calls', amount: 1 },
    })
  })

  test('rejects invalid hard-budget charges while compiling', () => {
    expect(() => compilePolicy([{
      id: 'invalid-budget',
      effect: 'allow',
      budget: { id: 'tool-calls', amount: 0 },
    }])).toThrow(/budget amount/i)
  })

  test('rejects duplicate rule identifiers while compiling', () => {
    expect(() => compilePolicy([
      { id: 'duplicate', effect: 'allow', actions: ['read'] },
      { id: 'duplicate', effect: 'deny', actions: ['write'] },
    ])).toThrow(/duplicate policy rule id/i)
  })

  test('snapshots caller-owned rules during compilation', () => {
    const rules: PolicyRule[] = [{
      id: 'allow-read',
      effect: 'allow',
      actions: ['read'],
    }]
    const compiled = compilePolicy(rules)
    rules[0]!.actions = ['write']

    expect(evaluatePolicy(compiled, { ...baseRequest, action: 'read' }).effect).toBe('allow')
    expect(evaluatePolicy(compiled, { ...baseRequest, action: 'write' }).effect).toBe('deny')
  })

  test('scores actions and context.initiators as disjunctions so narrower subject-scoped budgeted rules beat multi-action wildcard allow rules', () => {
    const decision = decide([
      {
        id: 'explicit-budgeted-worker',
        effect: 'allow',
        subject: { kind: 'background', id: 'worker-b1', workspace: '*' },
        actions: ['execute'],
        resource: { kind: 'automation', id: '*' },
        context: { initiators: ['background'] },
        budget: { id: 'test-b1', amount: 1 },
      },
      {
        id: 'wildcard-multi-action-baseline',
        effect: 'allow',
        subject: { kind: 'background', id: '*', workspace: '*' },
        actions: ['propose', 'inspect', 'execute', 'list', 'history', 'run-dry', 'wait-for-event', 'update'],
        resource: { kind: 'automation', id: '*' },
        context: { initiators: ['background'] },
      },
    ], {
      subject: { kind: 'background', id: 'worker-b1', workspace: '/work/projects/alpha' },
      action: 'execute',
      resource: { kind: 'automation', id: 'job-1' },
      context: { initiator: 'background' },
    })

    expect(decision).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'explicit-budgeted-worker',
      budget: { id: 'test-b1', amount: 1 },
    })

    // Adding more initiators to a disjunction does not outscore a narrower resource.id rule
    const initiatorDecision = decide([
      {
        id: 'narrow-resource',
        effect: 'allow',
        actions: ['read'],
        resource: { kind: 'filesystem', id: '/work/projects/alpha/README.md' },
        context: { initiators: ['foreground'] },
        budget: { id: 'read-cap', amount: 1 },
      },
      {
        id: 'multi-initiator-wildcard',
        effect: 'allow',
        actions: ['read'],
        resource: { kind: 'filesystem', id: '/work/projects/*' },
        context: { initiators: ['foreground', 'background', 'external'] },
      },
    ], {
      ...baseRequest,
      action: 'read',
      resource: { kind: 'filesystem', id: '/work/projects/alpha/README.md' },
    })

    expect(initiatorDecision.ruleId).toBe('narrow-resource')
    expect(initiatorDecision.budget).toEqual({ id: 'read-cap', amount: 1 })
  })

  test('gives concrete subject.id rules priority over generic RAY_BASELINE_RULES regardless of rule order or wildcard actions while preserving explicit deny', () => {
    const req: PolicyRequest = {
      subject: { kind: 'background', id: 'worker-b1', workspace: '/work/projects/alpha' },
      action: 'execute',
      resource: { kind: 'automation', id: 'job-1' },
      context: { initiator: 'background' },
    }
    const rB1: PolicyRule = {
      id: 'r-b1',
      effect: 'allow',
      subject: { kind: 'background', id: 'worker-b1', workspace: '*' },
      actions: ['execute'],
      resource: { kind: 'automation', id: '*' },
      budget: { id: 'test-b1', amount: 1 },
    }
    const rB1WildcardAction: PolicyRule = {
      id: 'r-b1-wild',
      effect: 'allow',
      subject: { kind: 'background', id: 'worker-b1' },
      actions: ['*'],
      resource: { kind: 'automation', id: '*' },
      budget: { id: 'test-b1', amount: 1 },
    }

    // Baseline rules listed BEFORE concrete subject.id rule
    expect(decide([...RAY_BASELINE_RULES, rB1], req)).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'r-b1',
      budget: { id: 'test-b1', amount: 1 },
    })

    // Concrete subject.id with wildcard action beats baseline regardless of order
    expect(decide([rB1WildcardAction, ...RAY_BASELINE_RULES], req)).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'r-b1-wild',
      budget: { id: 'test-b1', amount: 1 },
    })
    expect(decide([...RAY_BASELINE_RULES, rB1WildcardAction], req)).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'r-b1-wild',
      budget: { id: 'test-b1', amount: 1 },
    })

    // Explicit deny always takes precedence over matching allows
    const explicitDeny: PolicyRule = {
      id: 'explicit-deny-b1',
      effect: 'deny',
      actions: ['execute'],
      resource: { kind: 'automation', id: '*' },
    }
    expect(decide([...RAY_BASELINE_RULES, rB1, explicitDeny], req)).toEqual({
      effect: 'deny',
      reasonCode: 'rule-deny',
      ruleId: 'explicit-deny-b1',
    })
  })

  test('normalizes repeated wildcards in subject.id so "**" has zero specificity and loses to "event-triggers:*"', () => {
    const req: PolicyRequest = {
      subject: { kind: 'background', id: 'event-triggers:ci-watch', workspace: '/workspace' },
      action: 'execute',
      resource: { kind: 'automation', id: 'job-1' },
      context: { initiator: 'background' },
    }
    const doubleStar: PolicyRule = {
      id: 'double-star-wildcard',
      effect: 'allow',
      subject: { kind: 'background', id: '**' },
      actions: ['execute'],
      resource: { kind: 'automation', id: '*' },
    }
    const prefixWildcard: PolicyRule = {
      id: 'prefix-wildcard',
      effect: 'allow',
      subject: { kind: 'background', id: 'event-triggers:*' },
      actions: ['execute'],
      resource: { kind: 'automation', id: '*' },
      budget: { id: 'trigger-cap', amount: 1 },
    }

    expect(decide([doubleStar, prefixWildcard], req)).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'prefix-wildcard',
      budget: { id: 'trigger-cap', amount: 1 },
    })
    expect(decide([prefixWildcard, doubleStar], req)).toEqual({
      effect: 'allow',
      reasonCode: 'rule-allow',
      ruleId: 'prefix-wildcard',
      budget: { id: 'trigger-cap', amount: 1 },
    })
  })

  test('Tier 5: normalizes "**" wildcards in resource.id, actions, subject matchers, and destinations so narrower patterns strictly outrank "**"', () => {
    const resDoubleStar: PolicyRule = {
      id: 'allow-res-doublestar',
      effect: 'allow',
      subject: { id: 'ray-front' },
      actions: ['read'],
      resource: { kind: 'filesystem', id: '**' },
    }
    const resPrefix: PolicyRule = {
      id: 'allow-res-prefix',
      effect: 'allow',
      subject: { id: 'ray-front' },
      actions: ['read'],
      resource: { kind: 'filesystem', id: 'safe*' },
    }
    const resReq: PolicyRequest = {
      subject: { kind: 'agent', id: 'ray-front' },
      action: 'read',
      resource: { kind: 'filesystem', id: 'safe.txt' },
      context: { initiator: 'foreground' },
    }
    expect(decide([resDoubleStar, resPrefix], resReq).ruleId).toBe('allow-res-prefix')
    expect(decide([resPrefix, resDoubleStar], resReq).ruleId).toBe('allow-res-prefix')

    const actDoubleStar: PolicyRule = {
      id: 'allow-act-doublestar',
      effect: 'allow',
      subject: { id: 'ray-front' },
      actions: ['**'],
      resource: { kind: 'memory' },
    }
    const actPrefix: PolicyRule = {
      id: 'allow-act-prefix',
      effect: 'allow',
      subject: { id: 'ray-front' },
      actions: ['memory.*'],
      resource: { kind: 'memory' },
    }
    const actReq: PolicyRequest = {
      subject: { kind: 'agent', id: 'ray-front' },
      action: 'memory.write',
      resource: { kind: 'memory', id: 'm1' },
      context: { initiator: 'foreground' },
    }
    expect(decide([actDoubleStar, actPrefix], actReq).ruleId).toBe('allow-act-prefix')
    expect(decide([actPrefix, actDoubleStar], actReq).ruleId).toBe('allow-act-prefix')

    const destDoubleStar: PolicyRule = {
      id: 'allow-dest-doublestar',
      effect: 'allow',
      subject: { kind: '**' as never, workspace: '**', principal: '**', id: 'ray-front' },
      actions: ['fetch'],
      resource: { kind: '**' as never, id: '**' },
      destinations: ['**'],
    }
    const destPrefix: PolicyRule = {
      id: 'allow-dest-prefix',
      effect: 'allow',
      subject: { kind: 'ag*' as never, workspace: '/work/*', principal: 'owner/*', id: 'ray-front' },
      actions: ['fetch'],
      resource: { kind: 'net*' as never, id: 'api*' },
      destinations: ['https://example.com/*'],
    }
    const destReq: PolicyRequest = {
      subject: { kind: 'agent', id: 'ray-front', workspace: '/work/repo', principal: 'owner/1' },
      action: 'fetch',
      resource: { kind: 'network', id: 'api-v1' },
      destination: 'https://example.com/data',
      context: { initiator: 'foreground' },
    }
    expect(decide([destDoubleStar, destPrefix], destReq).ruleId).toBe('allow-dest-prefix')
    expect(decide([destPrefix, destDoubleStar], destReq).ruleId).toBe('allow-dest-prefix')
  })
})
