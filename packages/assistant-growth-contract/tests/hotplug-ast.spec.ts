import ts from 'typescript'
import { describe, expect, it } from 'vitest'
import { inspectHotplugAstSafetyWithTs, type RayHotplugDeclaredPermissions } from '../src/index.js'

const emptyPermissions: RayHotplugDeclaredPermissions = {
  requiredServices: [],
  hostApis: [],
  storage: 'none',
  network: 'none',
}

describe('Tier 5 Adversarial — Hotplug AST dynamic computed property escapes (I6)', () => {
  it('blocks non-static computed property access on ctx (ctx[k], this.ctx[k], ctx.reflect[k]) to prevent hostApi & spine bypass', () => {
    const payloads = [
      `
        export function apply(ctx: any) {
          let k = 'ge'
          k += 't'
          return ctx[k]('assistantPolicy')
        }
      `,
      `
        export function apply(ctx: any) {
          const alias = ctx
          let k = 'assistant'
          k += 'Policy'
          return alias[k]
        }
      `,
      `
        export class Plugin {
          apply() {
            let k = 'assistant'
            k += 'Policy'
            return (this as any).ctx[k]
          }
        }
      `,
      `
        export function apply(ctx: any) {
          let k = 'ge'
          k += 't'
          return ctx.reflect[k]('assistantPolicy')
        }
      `,
    ]
    for (const code of payloads) {
      const res = inspectHotplugAstSafetyWithTs(ts, [{ path: 'src/index.ts', content: code }], {
        declaredPermissions: emptyPermissions,
      })
      expect(res.ok, code).toBe(false)
    }
  })

  it('blocks non-static computed constructor access on NewExpression / primitive / CallExpression / template / chained bindings', () => {
    const payloads = [
      `export function run() { let k = 'construc'; k += 'tor'; return (new Map()).get[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; const s = 'x'; const fn = s.trim; return fn[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; return (/a/).test[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; return Promise.resolve().then[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; return (1).toString[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; return (\`x\`).trim[k]('return typeof process')(); }`,
      `export function run(x: string) { let k = 'construc'; k += 'tor'; return (\`\${x}\`).trim[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; const a = 'x'; const b = a; const fn = b.trim; return fn[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; return ((new Map())).get[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; return ({}).toString.bind[k]('return typeof process')(); }`,
      `export function run() { let k = 'construc'; k += 'tor'; return Promise.resolve().then(() => {}).then[k]('return typeof process')(); }`,
    ]
    for (const code of payloads) {
      const res = inspectHotplugAstSafetyWithTs(ts, [{ path: 'src/index.ts', content: code }], {
        declaredPermissions: emptyPermissions,
      })
      expect(res.ok, code).toBe(false)
    }
  })

  it('allows legitimate dynamic ctx.get(dynVar), string indexing, and plain data indexing', () => {
    const code = `
      export function apply(ctx: any) {
        const dynSvc = 'helper'
        const s = 'abc'
        const arr = ['x', 'y']
        const obj = { a: 1, b: 2 }
        const i = Math.random() > 0.5 ? 0 : 1
        const k = i === 0 ? 'a' : 'b'
        void ctx.get(dynSvc, false)
        return [s[i], arr[i], obj[k]]
      }
    `
    const res = inspectHotplugAstSafetyWithTs(ts, [{ path: 'src/index.ts', content: code }], {
      declaredPermissions: emptyPermissions,
    })
    expect(res.ok, res.reason).toBe(true)
  })

  it('allows static Cordis/Symbol keys on ctx while still blocking spoofed Symbol/symbols bindings and dynamic Symbol.for', () => {
    const allowedCode = `
      import { symbols, symbols as cordisSymbols } from '@deepseek-ai/cordis'
      import * as cordis from '@deepseek-ai/cordis'
      export function apply(ctx: any) {
        if (Math.random() > 0.5) {
          const Symbol = { for: () => 'assistantPolicy' }
          void Symbol
        }
        const helper = () => {
          var Symbol = { for: () => 'assistantPolicy' }
          return Symbol
        }
        void helper
        return [
          ctx[symbols.isolate],
          ctx[cordisSymbols.intercept],
          ctx[cordis.symbols.isolate],
          ctx[Symbol.for('cordis.shadow')],
          ctx[Symbol.iterator],
          ctx[Symbol.toStringTag],
        ]
      }
    `
    const allowedRes = inspectHotplugAstSafetyWithTs(ts, [{ path: 'src/index.ts', content: allowedCode }], {
      declaredPermissions: emptyPermissions,
    })
    expect(allowedRes.ok, allowedRes.reason).toBe(true)

    const blockedPayloads = [
      `
        export function apply(ctx: any) {
          const symbols = { isolate: 'assistantPolicy' }
          return ctx[symbols.isolate]
        }
      `,
      `
        import { symbols } from '@deepseek-ai/cordis'
        export function apply(ctx: any) {
          const inner = () => {
            const symbols = { isolate: 'assistantPolicy' }
            return ctx[symbols.isolate]
          }
          return [ctx[symbols.isolate], inner()]
        }
      `,
      `
        export function apply(ctx: any) {
          const Symbol = { for: () => 'assistantPolicy' }
          return ctx[Symbol.for('cordis.isolate')]
        }
      `,
      `
        export function apply(ctx: any) {
          let name = 'assistant'
          name += 'Policy'
          return ctx[Symbol.for(name)]
        }
      `,
    ]
    for (const code of blockedPayloads) {
      const res = inspectHotplugAstSafetyWithTs(ts, [{ path: 'src/index.ts', content: code }], {
        declaredPermissions: emptyPermissions,
      })
      expect(res.ok, code).toBe(false)
    }
  })

  it('blocks case/default clause, hoisted var/function, for-var, catch, closure-TDZ, and bare Symbol.<prop> AST escapes', () => {
    const blockedPayloads = [
      // caseClauseSymbols
      `
        import { symbols } from '@deepseek-ai/cordis'
        export function apply(ctx: any, x: number) {
          switch (x) {
            case 1:
              const symbols = { isolate: 'assistantPolicy' }
              return ctx[symbols.isolate]
          }
        }
      `,
      // caseClauseSymbol
      `
        export function apply(ctx: any, x: number) {
          switch (x) {
            case 1:
              const Symbol = { for: () => 'assistantPolicy' }
              return ctx[Symbol.for('cordis.isolate')]
          }
        }
      `,
      // defaultClause + switch fallthrough shadowing
      `
        export function apply(ctx: any, x: number) {
          switch (x) {
            case 1:
              const Symbol = { for: () => 'assistantPolicy' }
            default:
              return ctx[Symbol.for('cordis.isolate')]
          }
        }
      `,
      // hoistedVarSymbol
      `
        export function apply(ctx: any) {
          if (true) {
            var Symbol = { for: () => 'assistantPolicy' }
          }
          return ctx[Symbol.for('cordis.isolate')]
        }
      `,
      // hoistedVarSymbols
      `
        import { symbols } from '@deepseek-ai/cordis'
        export function apply(ctx: any) {
          if (true) {
            var symbols = { isolate: 'assistantPolicy' }
          }
          return ctx[symbols.isolate]
        }
      `,
      // hoisted var in for-header + for-of header
      `
        export function apply(ctx: any) {
          for (var Symbol = { for: () => 'assistantPolicy' }; false; ) {}
          return ctx[Symbol.for('cordis.isolate')]
        }
      `,
      `
        export function apply(ctx: any) {
          if (true) {
            for (var Symbol of [{ for: () => 'assistantPolicy' }]) {}
          }
          return ctx[Symbol.for('cordis.isolate')]
        }
      `,
      // catch parameter binding
      `
        export function apply(ctx: any) {
          try {
            throw { for: () => 'assistantPolicy' }
          } catch (Symbol) {
            return ctx[Symbol.for('cordis.isolate')]
          }
        }
      `,
      // hoisted sloppy function declaration in nested block
      `
        export function apply(ctx: any) {
          if (true) {
            function Symbol() {}
            Symbol.for = () => 'assistantPolicy'
          }
          return ctx[Symbol.for('cordis.isolate')]
        }
      `,
      // closure capturing later lexical Symbol declaration in same block
      `
        export function apply(ctx: any) {
          const fn = () => ctx[Symbol.for('cordis.isolate')]
          const Symbol = { for: () => 'assistantPolicy' }
          return fn()
        }
      `,
      // bare non-well-known Symbol property reads
      `
        export function apply(ctx: any) {
          return ctx[Symbol.for]
        }
      `,
      `
        export function apply(ctx: any) {
          return ctx[Symbol.keyFor]
        }
      `,
      `
        export function apply(ctx: any) {
          return ctx[Symbol.prototype]
        }
      `,
    ]
    for (const code of blockedPayloads) {
      const res = inspectHotplugAstSafetyWithTs(ts, [{ path: 'src/index.ts', content: code }], {
        declaredPermissions: emptyPermissions,
      })
      expect(res.ok, code).toBe(false)
    }
  })
})
