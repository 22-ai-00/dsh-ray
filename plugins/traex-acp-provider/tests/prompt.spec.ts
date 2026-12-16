import { createMessage, IMAGE_OFFLOAD_REQUIRED_CODE, LlmError, type GenerateOptions } from '@deepseek-ai/dsh-llm'
import { describe, expect, it } from 'vitest'
import {
  buildPrompt,
  buildPromptPayload,
  hasDelegatedToolEnvelopeMarker,
  parseDelegatedToolCalls,
  startsWithDelegatedToolEnvelope,
} from '../src/prompt.ts'

function request(): GenerateOptions {
  return {
    provider: 'traex-agent',
    model: 'default',
    system: 'Be concise.',
    messages: [
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: '你好' }] }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'other', model: 'model' },
        content: [{ type: 'reasoning', text: 'private' }, { type: 'text', text: 'Hello' }],
      }),
    ],
  }
}

describe('DSH request serialization', () => {
  it('keeps system and ordered messages while omitting historical reasoning', () => {
    const prompt = buildPrompt(request(), 100_000)
    expect(prompt).toContain('dsh-traex-acp-provider/v1')
    expect(prompt).toContain('Be concise.')
    expect(prompt).toContain('你好')
    expect(prompt).toContain('reasoning-omitted')
    expect(prompt).not.toContain('private')
  })

  it('serializes request-only user input without inventing a durable source', () => {
    const options = request()
    options.messages = [{ role: 'user', content: [{ type: 'text', text: 'one-shot input' }] }]
    const payload = JSON.parse(buildPrompt(options, 100_000).split('\n').slice(1).join('\n')) as { conversation: unknown[] }
    expect(payload.conversation).toEqual([{ role: 'user', content: [{ type: 'text', text: 'one-shot input' }] }])
  })

  it('projects tool-result images to bounded metadata text without reading image bytes', () => {
    const options = request()
    const callId = 'call-image-result' as never
    const longId = `opaque:${'i'.repeat(10_000)}`
    const longName = `${'n'.repeat(10_000)}.png`
    options.messages = [...options.messages, createMessage({
      role: 'tool',
      source: { kind: 'tool', callId },
      toolCallId: callId,
      content: [
          {
            type: 'image',
            attachment: {
              attachmentId: 'sha256:tool-image',
              mediaType: 'image/png',
              bytes: 2,
              width: 1,
              height: 1,
              name: 'tool.png',
              data: 'TOP_SECRET_IMAGE_BYTES',
            },
          } as never,
          {
            type: 'image',
            attachment: {
              attachmentId: longId,
              mediaType: 'image/webp',
              bytes: 123,
              width: 640,
              height: 480,
              name: longName,
            },
          } as never,
        ],
    })]

    const prompt = buildPrompt(options, 100_000)
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      conversation: Array<{ content: Array<{ content?: Array<{ type: string; text?: string }> }> }>
    }
    const projected = payload.conversation.at(-1)!.content[0]!.content!

    expect(projected[0]).toEqual({
      type: 'text',
      text: '[DSH image attachment omitted by text-only backend; '
        + 'attachmentId="sha256:tool-image"; mediaType="image/png"; bytes=2; '
        + 'width=1; height=1; name="tool.png"]',
    })
    expect(projected[1]!.type).toBe('text')
    expect(projected[1]!.text!.length).toBeLessThanOrEqual(640)
    expect(projected[1]!.text).toContain('mediaType="image/webp"')
    expect(projected[1]!.text).toContain('bytes=123; width=640; height=480')
    expect(projected[1]!.text).toContain('…')
    expect(prompt).not.toContain('TOP_SECRET_IMAGE_BYTES')
    expect(prompt).not.toContain('i'.repeat(1_000))
    expect(prompt).not.toContain('n'.repeat(1_000))
  })

  it('continues to reject a top-level image on the text-only ACP route', () => {
    const options = request()
    options.messages = [createMessage({
      role: 'user',
      source: { kind: 'user' },
      content: [{
        type: 'image',
        attachment: {
          attachmentId: 'sha256:user-image', mediaType: 'image/png', bytes: 1,
          width: 1, height: 1,
        },
      } as never],
    })]

    expect(() => buildPrompt(options, 100_000)).toThrow(/text-only DSH requests/)
  })

  it('delegates DSH tool schemas without treating availability as authorization', () => {
    const options = request()
    options.tools = [{
      name: 'read',
      description: 'Read a workspace file.',
      parameters: {
        type: 'object',
        properties: { path: { type: 'string' } },
        required: ['path'],
      },
    }]

    const prompt = buildPrompt(options, 100_000)

    expect(prompt).toContain('dsh-tool-calls/v1')
    expect(prompt).toContain('do not invoke TraeX-native tools')
    expect(prompt).toContain('The first output character must be {')
    expect(prompt).toContain('Declared tools describe availability, not authorization')
    expect(prompt).toContain('rejected or denied by the user, by policy, or because authorization is absent')
    expect(prompt).toContain('correct invalid arguments through authorized read-only discovery')
    expect(prompt).toContain('later authorized user or system instruction explicitly permits it')
    expect(prompt).toContain('honestly report that the requested work is blocked')
    expect(prompt).toContain('request it now instead of merely describing future work')
    expect(prompt).toContain('never a JSON-encoded string')
    expect(prompt).toContain('RFC 8259 JSON escaping')
    expect(prompt).toContain('"name":"read"')
    expect(prompt).toContain('"description":"Read a workspace file."')
    expect(prompt).toContain('"required":["path"]')
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as { constraints: { tools: { responseFormat: { calls: Array<{ arguments: unknown }> } } } }
    expect(payload.constraints.tools.responseFormat.calls[0]!.arguments).toEqual({ '<parameter name>': '<value matching that parameter schema>' })
  })

  it('preserves denied tool history and later user instructions across serialization', () => {
    const options = request()
    const callId = 'call-bash-denied' as never
    options.tools = [{ name: 'bash', description: 'Run a shell command.', parameters: { type: 'object' } }]
    options.messages = [
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: 'Run `bash` to inspect the repository.' }],
      }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'traex-agent', model: 'default' },
        content: [{ type: 'tool-call', id: callId, name: 'bash', arguments: '{"command":"pwd"}' }],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId },
        toolCallId: callId,
        isError: true,
        content: [{ type: 'text', text: 'Denied by policy: shell access is not authorized.' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: 'Do not retry it; summarize the blocker and continue permitted analysis.' }],
      }),
    ]

    const prompt = buildPrompt(options, 100_000)
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      conversation: Array<{ role: string; content: unknown[] }>
    }

    expect(payload.conversation).toEqual([
      { role: 'user', content: [{ type: 'text', text: 'Run `bash` to inspect the repository.' }] },
      { role: 'assistant', content: [{ type: 'tool-call', id: callId, name: 'bash', arguments: '{"command":"pwd"}' }] },
      {
        role: 'tool',
        content: [{
          type: 'tool-result', toolCallId: callId, isError: true,
          content: [{ type: 'text', text: 'Denied by policy: shell access is not authorized.' }],
        }],
      },
      { role: 'user', content: [{ type: 'text', text: 'Do not retry it; summarize the blocker and continue permitted analysis.' }] },
    ])
  })

  it('recovers a valid tool envelope accidentally wrapped in a progress preamble', () => {
    const tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const response = '我先读取关键源码，然后继续分析。\n\n'
      + '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"path":"README.md"}}]}'

    expect(parseDelegatedToolCalls(response, tools)).toEqual([
      { name: 'read', arguments: '{"path":"README.md"}' },
    ])
  })

  it('accepts one JSON-encoded object for a delegated tool call', () => {
    const tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const response = '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":"{\\"path\\":\\"README.md\\"}"}]}'
    expect(parseDelegatedToolCalls(response, tools)).toEqual([
      { name: 'read', arguments: '{"path":"README.md"}' },
    ])
  })

  it.each([
    ['null', null],
    ['array', []],
    ['malformed string', '{not-json}'],
    ['double-encoded object', '"{}"'],
    ['decoded scalar', '42'],
  ])('rejects a delegated tool call with %s arguments', (_name, argumentsValue) => {
    const tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const response = JSON.stringify({ protocol: 'dsh-tool-calls/v1', calls: [{ name: 'read', arguments: argumentsValue }] })
    expect(() => parseDelegatedToolCalls(response, tools)).toThrow(/invalid or unavailable DSH tool/u)
  })

  it('does not reinterpret ordinary prose containing unrelated JSON as a tool request', () => {
    const tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    expect(parseDelegatedToolCalls('Result: {"status":"ok"}', tools)).toBeUndefined()
  })

  it('fails closed for an embedded envelope that names an unavailable tool', () => {
    const tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const response = '准备执行。\n'
      + '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"pwd"}}]}'
    expect(() => parseDelegatedToolCalls(response, tools)).toThrow(/unavailable DSH tool/)
  })

  it('enforces a UTF-8 prompt bound', () => {
    expect(() => buildPrompt(request(), 10)).toThrow(/configured limit/)
  })

  it('marks an oversized prompt with a routable cause and an actionable remedy', () => {
    // The bound exists only to cap local memory: the prompt travels as an ACP stdin text block,
    // never as argv, so the failure must stay routable rather than surfacing unclassified.
    expect(() => buildPrompt(request(), 10)).toThrow(/maxPromptBytes/)
    try {
      buildPrompt(request(), 10)
      expect.unreachable('an oversized prompt must throw')
    } catch (error) {
      expect((error as Error).cause).toBe('prompt-limit')
    }
  })

  it('fails closed for unknown or extension content blocks', () => {
    const options = request()
    options.messages = [{
      ...options.messages[0]!,
      content: [{ type: 'future-extension', payload: 'secret' } as never],
    }]
    expect(() => buildPrompt(options, 100_000)).toThrow(/does not support content block type/)
  })

  it('customizes native-tool prohibition wording for Antigravity while keeping the dsh-traex-acp-provider/v1 envelope', () => {
    const options = request()
    options.tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const prompt = buildPrompt(options, 100_000, 'Antigravity')
    expect(prompt).toContain('dsh-traex-acp-provider/v1')
    expect(prompt).toContain('do not invoke Antigravity-native tools')
    expect(prompt).not.toContain('TraeX-native tools')
  })

  it('keeps schemas but forbids tool delegation during an attested compaction request', () => {
    const options = request()
    options.purpose = 'compaction' as never
    options.tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const prompt = buildPrompt(options, 100_000, 'Antigravity')
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      instruction: string
      constraints: { purpose: string; tools: { available: unknown[] } }
    }
    expect(payload.instruction).toContain('Produce only the requested compaction checkpoint')
    expect(payload.instruction).toContain('Do not request or invoke any tool')
    expect(payload.instruction).toContain('do not emit a DSH tool-call JSON envelope')
    expect(payload.constraints).toMatchObject({
      purpose: 'compaction',
      tools: { available: [{ name: 'read' }] },
    })
    expect(payload.constraints.tools.available[0]).toEqual({ name: 'read' })
  })

  it('deduplicates superseded runtime-context snapshots and skill-catalogs, places constraints before conversation, and adds Antigravity plan guard', () => {
    const options = request()
    const tools = Array.from({ length: 80 }, (_, index) => ({
      name: `tool_${index}`,
      description: `Tool ${index} description ${'x'.repeat(200)}`,
      parameters: { type: 'object', properties: { arg: { type: 'string', description: 'y'.repeat(300) } } },
    }))
    options.tools = tools
    const runtimeSnapshots = Array.from({ length: 18 }, (_, index) => createMessage({
      role: 'user',
      source: {
        kind: 'runtime-context',
        form: 'snapshot',
        sections: [{ name: 'memory', text: `snapshot-${index}:${'M'.repeat(10_000)}` }],
      } as never,
      content: [{ type: 'text', text: `<system-reminder>\nsnapshot-${index}:${'M'.repeat(10_000)}\n</system-reminder>` }],
    }))
    const oldCatalog = createMessage({
      role: 'user',
      source: {
        kind: 'skill-catalog',
        form: 'catalog',
        entries: [{ name: 'old-skill', description: 'old' }],
      } as never,
      content: [{ type: 'text', text: `OLD_CATALOG:${'C'.repeat(40_000)}` }],
    })
    const newCatalog = createMessage({
      role: 'user',
      source: {
        kind: 'skill-catalog',
        form: 'catalog',
        update: true,
        entries: [{ name: 'new-skill', description: 'new' }],
      } as never,
      content: [{ type: 'text', text: 'NEW_CATALOG:new-skill' }],
    })
    const latestQuestion = createMessage({
      role: 'user',
      source: { kind: 'user' },
      content: [{ type: 'text', text: '你现在什么版本' }],
    })
    options.messages = [
      ...runtimeSnapshots.slice(0, 9),
      oldCatalog,
      ...runtimeSnapshots.slice(9),
      newCatalog,
      latestQuestion,
    ]

    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    expect(Buffer.byteLength(prompt, 'utf8')).toBeLessThan(184_320)
    expect(prompt.indexOf('"constraints":')).toBeLessThan(prompt.indexOf('"conversation":'))

    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      instruction: string
      constraints: { tools: { available: unknown[] } }
      conversation: Array<{ content: Array<{ text?: string }> }>
    }
    expect(payload.instruction).toContain('never invoke exit_plan_mode')
    expect(payload.constraints.tools.available).toHaveLength(80)
    const serializedConversation = JSON.stringify(payload.conversation)
    expect(serializedConversation).not.toContain('snapshot-0:')
    expect(serializedConversation).not.toContain('snapshot-16:')
    expect(serializedConversation).toContain('snapshot-17:')
    expect(serializedConversation).not.toContain('OLD_CATALOG:')
    expect(serializedConversation).toContain('NEW_CATALOG:new-skill')
    expect(serializedConversation).toContain('你现在什么版本')
  })

  it('bounds oversized shadowed compaction history with UTF-8 multi-byte safety while keeping COMPACTION_INSTRUCTION intact', () => {
    const options = request()
    options.purpose = 'compaction' as never
    options.tools = Array.from({ length: 80 }, (_, index) => ({
      name: `tool_${index}`,
      description: 'z'.repeat(400),
      parameters: { type: 'object', properties: { p: { type: 'string', description: 'w'.repeat(400) } } },
    }))
    const emojiBlock = '中文测试😀'.repeat(3_000)
    const directive = 'Produce exact structured compaction checkpoint now.'
    options.messages = [
      createMessage({ role: 'system', source: { kind: 'system-prompt' } as never, content: [{ type: 'text', text: 'SYS_HEAD' }] }),
      ...Array.from({ length: 14 }, (_, index) => createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: `MSG_${index}_${emojiBlock}` }],
      })),
      { role: 'user', content: [{ type: 'text', text: directive }] },
    ]

    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    expect(Buffer.byteLength(prompt, 'utf8')).toBeLessThanOrEqual(184_320)
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      constraints: { tools: { available: Array<Record<string, unknown>> } }
      conversation: Array<{ role: string; content: Array<{ text?: string }> }>
    }
    expect(payload.constraints.tools.available[0]).toEqual({ name: 'tool_0' })
    expect(payload.conversation[0]).toEqual({ role: 'system', content: [{ type: 'text', text: 'SYS_HEAD' }] })
    expect(payload.conversation.at(-1)).toEqual({ role: 'user', content: [{ type: 'text', text: directive }] })
    expect(JSON.stringify(payload)).not.toMatch(/[\ud800-\udfff]/u)
  })

  it('uses Pass 2 omission binary search to retain the newest compaction messages within maxPromptBytes', () => {
    const options = request()
    options.purpose = 'compaction' as never
    options.tools = []
    const directive = 'Produce exact structured compaction checkpoint now.'
    options.messages = [
      createMessage({ role: 'system', source: { kind: 'system-prompt' } as never, content: [{ type: 'text', text: 'SYS_HEAD' }] }),
      ...Array.from({ length: 30 }, (_, index) => createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: `MSG_${String(index).padStart(2, '0')}_${'B'.repeat(9_000)}` }],
      })),
      { role: 'user', content: [{ type: 'text', text: directive }] },
    ]

    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    expect(Buffer.byteLength(prompt, 'utf8')).toBeLessThanOrEqual(184_320)
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      conversation: Array<{ role: string; content: Array<{ text?: string }> }>
    }
    expect(payload.conversation[0]).toEqual({ role: 'system', content: [{ type: 'text', text: 'SYS_HEAD' }] })
    expect(payload.conversation[1]).toEqual({
      role: 'user',
      content: [{
        type: 'text',
        text: '[Earlier conversation messages omitted to fit local ACP prompt byte limit during compaction.]',
      }],
    })
    expect(payload.conversation.at(-2)?.content[0]?.text).toMatch(/^MSG_29_B+…\[truncated for compaction\]$/u)
    expect(payload.conversation.at(-1)).toEqual({ role: 'user', content: [{ type: 'text', text: directive }] })
  })

  it('throws cause prompt-limit when even minimal compaction envelope exceeds maxPromptBytes', () => {
    const options = request()
    options.purpose = 'compaction' as never
    options.tools = []
    options.messages = [
      createMessage({ role: 'system', source: { kind: 'system-prompt' } as never, content: [{ type: 'text', text: 'SYS_HEAD' }] }),
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'old context' }] }),
      { role: 'user', content: [{ type: 'text', text: 'Compact now.' }] },
    ]

    let caught: unknown
    try {
      buildPrompt(options, 100, 'Antigravity')
    } catch (error) {
      caught = error
    }
    expect(caught).toBeInstanceOf(Error)
    expect((caught as Error).cause).toBe('prompt-limit')
  })

  it('never splits UTF-16 surrogate pairs at the 8192-byte boundary and truncates nested tool-result blocks in compaction', () => {
    const options = request()
    options.purpose = 'compaction' as never
    options.tools = []
    const boundaryText = `${'a'.repeat(8_191)}😀${'tail'.repeat(500)}`
    const callId = 'call-compaction-nested' as never
    const directive = 'Compact cleanly.'
    options.messages = [
      createMessage({ role: 'system', source: { kind: 'system-prompt' } as never, content: [{ type: 'text', text: 'SYS_HEAD' }] }),
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: boundaryText }] }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId },
        toolCallId: callId,
        content: [{ type: 'text', text: `NESTED_TOOL_${'b'.repeat(9_000)}` }],
      }),
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'c'.repeat(2_000) }] }),
      { role: 'user', content: [{ type: 'text', text: directive }] },
    ]

    const prompt = buildPrompt(options, 21_000, 'Antigravity')
    expect(Buffer.byteLength(prompt, 'utf8')).toBeLessThanOrEqual(21_000)
    expect(prompt).not.toMatch(/[\ud800-\udfff]/u)
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      conversation: Array<{
        role: string
        content: Array<{ type: string; text?: string; content?: Array<{ type: string; text?: string }> }>
      }>
    }
    const surrogateMsg = payload.conversation.find(message => message.content[0]?.text?.startsWith('a'))
    expect(surrogateMsg?.content[0]?.text).toBe(`${'a'.repeat(8_191)}…[truncated for compaction]`)
    const toolMsg = payload.conversation.find(message => message.role === 'tool')
    expect(toolMsg?.content[0]?.type).toBe('tool-result')
    expect(toolMsg?.content[0]?.content?.[0]?.text).toMatch(/^NESTED_TOOL_b+…\[truncated for compaction\]$/u)
    expect(Buffer.byteLength(toolMsg?.content[0]?.content?.[0]?.text ?? '', 'utf8')).toBeLessThan(8_250)
  })

  it('retains earlier skill-catalog messages when a newer skill-catalog omits update: true', () => {
    const options = request()
    options.tools = []
    const firstCatalog = createMessage({
      role: 'user',
      source: {
        kind: 'skill-catalog',
        form: 'catalog',
        entries: [{ name: 'skill-a', description: 'First skill' }],
      } as never,
      content: [{ type: 'text', text: 'FIRST_CATALOG_KEEP' }],
    })
    const secondCatalog = createMessage({
      role: 'user',
      source: {
        kind: 'skill-catalog',
        form: 'catalog',
        entries: [{ name: 'skill-b', description: 'Second skill' }],
      } as never,
      content: [{ type: 'text', text: 'SECOND_CATALOG_KEEP' }],
    })
    options.messages = [firstCatalog, secondCatalog]

    const prompt = buildPrompt(options, 100_000, 'Antigravity')
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      conversation: Array<{ content: Array<{ text?: string }> }>
    }
    const serialized = JSON.stringify(payload.conversation)
    expect(serialized).toContain('FIRST_CATALOG_KEEP')
    expect(serialized).toContain('SECOND_CATALOG_KEEP')
  })

  it('compacts a realistic 99-tool (~69 KB) schema while preserving structural constraints and tool-call parsing', () => {
    const options = request()
    const tools = Array.from({ length: 99 }, (_, index) => ({
      name: `dsh_tool_${String(index).padStart(2, '0')}`,
      description: `Execute structured operation ${index} across workspace resources with validation. ${'Verbose usage guidance. '.repeat(10)}`,
      parameters: index === 0
        ? {
            $schema: 'https://json-schema.org/draft/2020-12/schema',
            title: 'Tool0Input',
            description: 'Root schema description for tool 0',
            type: 'object',
            additionalProperties: false,
            required: ['action', 'target'],
            examples: [{ action: 'read', target: { path: 'README.md' } }],
            properties: {
              action: {
                type: 'string',
                enum: ['read', 'list', 'inspect'],
                title: 'ActionTitle',
                description: `Action selector for tool 0. ${'Detailed prose '.repeat(8)}`,
              },
              target: {
                type: 'object',
                additionalProperties: false,
                required: ['path'],
                description: 'Target object description',
                properties: {
                  path: {
                    type: 'string',
                    description: 'Deep nested path description that should be stripped in compact mode',
                  },
                  title: {
                    type: 'string',
                    description: 'A real parameter literally named title',
                  },
                },
              },
              tags: {
                type: 'array',
                items: {
                  anyOf: [
                    { type: 'string', description: 'Deep branch description' },
                    { type: 'number' },
                  ],
                },
              },
            },
          }
        : {
            $schema: 'https://json-schema.org/draft/2020-12/schema',
            title: `Tool${index}Input`,
            description: `Root schema description for tool ${index}`,
            type: 'object',
            additionalProperties: false,
            required: ['path'],
            examples: [{ path: 'README.md', mode: 'read' }],
            properties: {
              path: {
                type: 'string',
                title: 'PathTitle',
                description: `Target file path for tool ${index}. ${'Detailed parameter guidance. '.repeat(6)}`,
              },
              mode: {
                type: 'string',
                enum: ['read', 'inspect'],
                description: `Mode selector for tool ${index}. ${'Mode guidance. '.repeat(4)}`,
              },
            },
          },
    }))
    const rawToolsBytes = Buffer.byteLength(JSON.stringify(tools), 'utf8')
    expect(rawToolsBytes).toBeGreaterThanOrEqual(65_000)

    options.tools = tools
    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      constraints: {
        tools: {
          available: Array<{
            name: string
            description?: string
            parameters: Record<string, unknown>
          }>
        }
      }
    }

    const available = payload.constraints.tools.available
    const compactedToolsBytes = Buffer.byteLength(JSON.stringify(available), 'utf8')
    expect(available).toHaveLength(99)
    expect(compactedToolsBytes).toBeLessThan(35_000)
    expect(compactedToolsBytes).toBeLessThan(Math.floor(rawToolsBytes * 0.45))

    const sample = available[0]!
    expect(sample.name).toBe('dsh_tool_00')
    expect(sample.description?.length).toBeLessThanOrEqual(80)
    expect(sample.parameters).toEqual({
      type: 'object',
      additionalProperties: false,
      required: ['action', 'target'],
      properties: {
        action: {
          type: 'string',
          enum: ['read', 'list', 'inspect'],
        },
        target: {
          type: 'object',
          additionalProperties: false,
          required: ['path'],
          properties: {
            path: { type: 'string' },
            title: { type: 'string' },
          },
        },
        tags: {
          type: 'array',
          items: {
            anyOf: [
              { type: 'string' },
              { type: 'number' },
            ],
          },
        },
      },
    })

    const envelope = JSON.stringify({
      protocol: 'dsh-tool-calls/v1',
      calls: [{
        name: 'dsh_tool_98',
        arguments: { path: 'src/prompt.ts', mode: 'read' },
      }],
    })
    expect(parseDelegatedToolCalls(envelope, tools)).toEqual([{
      name: 'dsh_tool_98',
      arguments: '{"path":"src/prompt.ts","mode":"read"}',
    }])
  })

  it('keeps concise top-level and parameter descriptions on small tool catalogs while stripping non-structural metadata', () => {
    const options = request()
    options.tools = [{
      name: 'lookup',
      description: 'Lookup a workspace symbol by name and optional scope.',
      parameters: {
        $schema: 'https://json-schema.org/draft/2020-12/schema',
        title: 'LookupInput',
        description: 'Duplicate root schema description',
        type: 'object',
        required: ['query'],
        examples: [{ query: 'buildPrompt' }],
        properties: {
          query: {
            type: 'string',
            title: 'QueryTitle',
            description: 'Symbol query string.',
          },
          nested: {
            type: 'object',
            properties: {
              filter: {
                type: 'string',
                description: 'Deep nested description omitted even on small catalogs.',
              },
            },
          },
        },
      },
    }]

    const prompt = buildPrompt(options, 100_000, 'Antigravity')
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      constraints: { tools: { available: Array<Record<string, unknown>> } }
    }
    expect(payload.constraints.tools.available).toEqual([{
      name: 'lookup',
      description: 'Lookup a workspace symbol by name and optional scope.',
      parameters: {
        type: 'object',
        required: ['query'],
        properties: {
          query: {
            type: 'string',
            description: 'Symbol query string.',
          },
          nested: {
            type: 'object',
            properties: {
              filter: { type: 'string' },
            },
          },
        },
      },
    }])
  })

  it('bounds earlier tool outputs under 184_320 bytes while preserving the latest trailing tool-result batch verbatim', () => {
    const options = request()
    options.system = 'S'.repeat(6_000)
    options.tools = Array.from({ length: 99 }, (_, index) => ({
      name: `tool_${index}`,
      description: `Tool ${index} performs action ${index}. ${'Extra description text. '.repeat(8)}`,
      parameters: {
        $schema: 'https://json-schema.org/draft/2020-12/schema',
        type: 'object',
        required: ['path'],
        properties: {
          path: { type: 'string', description: 'Workspace path argument '.repeat(5) },
          mode: { type: 'string', enum: ['full', 'slice'], description: 'Read mode '.repeat(5) },
        },
      },
    }))

    const skillCatalog = createMessage({
      role: 'user',
      source: {
        kind: 'skill-catalog',
        form: 'catalog',
        update: true,
        entries: [{ name: 'dsh-doc', description: 'Docs' }],
      } as never,
      content: [{ type: 'text', text: `<available_skills>${'K'.repeat(41_000)}</available_skills>` }],
    })
    const olderCallA = 'call-old-a' as never
    const olderCallB = 'call-old-b' as never
    const olderCallC = 'call-old-c' as never
    const latestCall1 = 'call-latest-1' as never
    const latestCall2 = 'call-latest-2' as never
    const oldOutputA = `${'OLD_A_中文😀'.repeat(2_000)}_END_A`
    const oldOutputB = `${'OLD_B_'.repeat(6_500)}_END_B`
    const oldOutputC = `${'OLD_C_'.repeat(6_500)}_END_C`
    const latestOutput1 = `LATEST_BATCH_1_${'L1'.repeat(12_000)}_TAIL1`
    const latestOutput2 = `LATEST_BATCH_2_${'L2'.repeat(10_000)}_TAIL2`
    const totalToolBytes = Buffer.byteLength(
      oldOutputA + oldOutputB + oldOutputC + latestOutput1 + latestOutput2,
      'utf8',
    )
    expect(totalToolBytes).toBeGreaterThan(150_000)

    options.messages = [
      skillCatalog,
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Inspect files' }] }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        content: [
          { type: 'tool-call', id: olderCallA, name: 'tool_0', arguments: '{"path":"a.ts"}' },
          { type: 'tool-call', id: olderCallB, name: 'tool_0', arguments: '{"path":"b.ts"}' },
        ],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId: olderCallA },
        toolCallId: olderCallA,
        content: [{ type: 'text', text: oldOutputA }],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId: olderCallB },
        toolCallId: olderCallB,
        content: [{ type: 'text', text: oldOutputB }],
      }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        content: [{ type: 'tool-call', id: olderCallC, name: 'tool_0', arguments: '{"path":"c.ts"}' }],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId: olderCallC },
        toolCallId: olderCallC,
        content: [{ type: 'text', text: oldOutputC }],
      }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        content: [
          { type: 'tool-call', id: latestCall1, name: 'tool_0', arguments: '{"path":"latest1.ts"}' },
          { type: 'tool-call', id: latestCall2, name: 'tool_0', arguments: '{"path":"latest2.ts"}' },
        ],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId: latestCall1 },
        toolCallId: latestCall1,
        content: [{ type: 'text', text: latestOutput1 }],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId: latestCall2 },
        toolCallId: latestCall2,
        content: [{ type: 'text', text: latestOutput2 }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'runtime-context', form: 'snapshot', sections: [{ name: 'cwd', text: '/workspace' }] } as never,
        content: [{ type: 'text', text: '<system-reminder>cwd=/workspace</system-reminder>' }],
      }),
    ]

    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    expect(Buffer.byteLength(prompt, 'utf8')).toBeLessThanOrEqual(184_320)
    expect(prompt).not.toMatch(/[\ud800-\udfff]/u)

    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      conversation: Array<{
        role: string
        content: Array<{ type: string; toolCallId?: string; content?: Array<{ type: string; text?: string }> }>
      }>
    }
    const toolMessages = payload.conversation.filter(message => message.role === 'tool')
    expect(toolMessages).toHaveLength(5)

    for (const earlier of toolMessages.slice(0, 3)) {
      const text = earlier.content[0]?.content?.[0]?.text ?? ''
      expect(text).toContain('…[earlier tool output truncated to fit local ACP prompt byte limit; re-read specific line range if needed]')
    }
    expect(toolMessages[0]!.content[0]?.content?.[0]?.text).not.toContain('_END_A')
    expect(toolMessages[3]!.content[0]?.content?.[0]?.text).toBe(latestOutput1)
    expect(toolMessages[4]!.content[0]?.content?.[0]?.text).toBe(latestOutput2)
  })

  it('bounds already-answered historical tool output on later turns but fails closed with prompt-limit when trailing batch or single message is irreducible', () => {
    const answeredCall = 'call-answered' as never
    const answeredOptions = request()
    answeredOptions.messages = [
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Read file' }] }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'default' },
        content: [{ type: 'tool-call', id: answeredCall, name: 'read', arguments: '{}' }],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId: answeredCall },
        toolCallId: answeredCall,
        content: [{ type: 'text', text: 'A'.repeat(25_000) }],
      }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'default' },
        content: [{ type: 'text', text: 'Summarized the file.' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: 'Follow-up question.' }],
      }),
    ]
    const boundedAnsweredPrompt = buildPrompt(answeredOptions, 10_000, 'Antigravity')
    expect(Buffer.byteLength(boundedAnsweredPrompt, 'utf8')).toBeLessThanOrEqual(10_000)
    expect(boundedAnsweredPrompt).toContain('…[earlier tool output truncated to fit local ACP prompt byte limit; re-read specific line range if needed]')

    const trailingOnlyCall = 'call-oversized-trailing' as never
    const oversizedTrailing = request()
    oversizedTrailing.messages = [
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Read huge file' }] }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'default' },
        content: [{ type: 'tool-call', id: trailingOnlyCall, name: 'read', arguments: '{}' }],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId: trailingOnlyCall },
        toolCallId: trailingOnlyCall,
        content: [{ type: 'text', text: 'Z'.repeat(190_000) }],
      }),
    ]
    let trailingError: unknown
    try {
      buildPrompt(oversizedTrailing, 184_320, 'Antigravity')
    } catch (error) {
      trailingError = error
    }
    expect(trailingError).toBeInstanceOf(Error)
    expect((trailingError as Error).cause).toBe('prompt-limit')

    const oversizedUser = request()
    oversizedUser.messages = [
      createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'U'.repeat(190_000) }] }),
    ]
    let userError: unknown
    try {
      buildPrompt(oversizedUser, 184_320, 'Antigravity')
    } catch (error) {
      userError = error
    }
    expect(userError).toBeInstanceOf(Error)
    expect((userError as Error).cause).toBe('prompt-limit')
  })

  it('serializes user and read_image tool-result images with 1-based descriptors and preserves order across earlier tool truncation', () => {
    const userImg = {
      attachmentId: 'sha256:user-1',
      mediaType: 'image/png',
      bytes: 1_024,
      width: 640,
      height: 480,
      name: `${'u'.repeat(300)}.png`,
    } as never
    const oldToolImg = {
      attachmentId: 'sha256:tool-old',
      mediaType: 'image/jpeg',
      bytes: 2_048,
      width: 800,
      height: 600,
    } as never
    const latestToolImg = {
      attachmentId: 'sha256:tool-latest',
      mediaType: 'image/webp',
      bytes: 4_096,
      width: 1024,
      height: 768,
      name: 'screen.webp',
    } as never
    const oldCall = 'call-old-read-image' as never
    const latestCall = 'call-latest-read-image' as never
    const options: GenerateOptions = {
      provider: 'agy-agent',
      model: 'gemini-pro-orchestrator-neon',
      system: 'Inspect screenshots carefully.',
      tools: [{ name: 'read_image', description: 'Read an image.', parameters: { type: 'object' } }],
      messages: [
        createMessage({
          role: 'user',
          source: { kind: 'user' },
          content: [
            { type: 'text', text: 'Compare these screenshots.' },
            { type: 'image', attachment: userImg },
          ],
        }),
        createMessage({
          role: 'assistant',
          source: { kind: 'model', provider: 'agy-agent', model: 'gemini-pro-orchestrator-neon' },
          content: [{ type: 'tool-call', id: oldCall, name: 'read_image', arguments: '{"path":"old.png"}' }],
        }),
        createMessage({
          role: 'tool',
          source: { kind: 'tool', callId: oldCall },
          toolCallId: oldCall,
          content: [
            { type: 'text', text: `OLD_META_${'M'.repeat(185_000)}_TAIL` },
            { type: 'image', attachment: oldToolImg },
          ],
        }),
        createMessage({
          role: 'assistant',
          source: { kind: 'model', provider: 'agy-agent', model: 'gemini-pro-orchestrator-neon' },
          content: [{ type: 'tool-call', id: latestCall, name: 'read_image', arguments: '{"path":"latest.webp"}' }],
        }),
        createMessage({
          role: 'tool',
          source: { kind: 'tool', callId: latestCall },
          toolCallId: latestCall,
          content: [
            { type: 'text', text: 'LATEST_META_KEEP' },
            { type: 'image', attachment: latestToolImg },
          ],
        }),
      ],
    }

    const built = buildPromptPayload(options, 184_320, 'Antigravity', { allowImages: true })
    expect(Buffer.byteLength(built.prompt, 'utf8')).toBeLessThanOrEqual(184_320)
    expect(built.imageRefs).toEqual([userImg, oldToolImg, latestToolImg])

    const payload = JSON.parse(built.prompt.slice(built.prompt.indexOf('{'))) as {
      instruction: string
      conversation: Array<{
        role: string
        content: Array<{ type: string; index?: number; mediaType?: string; width?: number; height?: number; name?: string; text?: string; content?: Array<Record<string, unknown>> }>
      }>
    }
    expect(payload.instruction).toContain(
      'Attached ACP image blocks follow this JSON request in 1-based order: each {"type":"image","index":N,...} entry in conversation or tool-result content corresponds to the Nth attached image.',
    )
    expect(payload.conversation[0]?.content[1]).toMatchObject({
      type: 'image',
      index: 1,
      mediaType: 'image/png',
      width: 640,
      height: 480,
    })
    expect(payload.conversation[0]?.content[1]?.name?.length).toBeLessThanOrEqual(128)
    expect(payload.conversation[0]?.content[1]?.name).toContain('…')

    const earlierToolBlocks = payload.conversation[2]?.content[0]?.content ?? []
    expect((earlierToolBlocks[0] as { text?: string })?.text).toContain('…[earlier tool output truncated to fit local ACP prompt byte limit')
    expect(earlierToolBlocks[1]).toEqual({
      type: 'image',
      index: 2,
      mediaType: 'image/jpeg',
      width: 800,
      height: 600,
    })
    expect(earlierToolBlocks[1]).not.toHaveProperty('name')

    const latestToolBlocks = payload.conversation[4]?.content[0]?.content ?? []
    expect(latestToolBlocks[0]).toEqual({ type: 'text', text: 'LATEST_META_KEEP' })
    expect(latestToolBlocks[1]).toEqual({
      type: 'image',
      index: 3,
      mediaType: 'image/webp',
      width: 1024,
      height: 768,
      name: 'screen.webp',
    })
  })

  it('enforces maxRequestImageBytes with IMAGE_OFFLOAD_REQUIRED and projects offloaded: true placeholders cleanly', () => {
    const img1 = { attachmentId: 'sha256:img1', mediaType: 'image/png', bytes: 600, width: 10, height: 10, name: 'a.png' } as never
    const img2 = { attachmentId: 'sha256:img2', mediaType: 'image/png', bytes: 600, width: 10, height: 10, name: 'b.png' } as never
    const img3 = { attachmentId: 'sha256:img3', mediaType: 'image/png', bytes: 600, width: 10, height: 10, name: 'c.png' } as never
    const callId = 'call-img' as never
    const messages = [
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'image', attachment: img1 }, { type: 'image', attachment: img2 }],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId },
        toolCallId: callId,
        content: [{ type: 'image', attachment: img3 }],
      }),
    ]

    let caught: unknown
    try {
      buildPromptPayload({ provider: 'agy-agent', model: 'default', messages }, 100_000, 'Antigravity', {
        allowImages: true,
        maxRequestImageBytes: 1_000,
      })
    } catch (error) {
      caught = error
    }
    expect(caught).toBeInstanceOf(LlmError)
    expect((caught as LlmError).code).toBe(IMAGE_OFFLOAD_REQUIRED_CODE)
    expect((caught as LlmError).failure).toMatchObject({
      code: IMAGE_OFFLOAD_REQUIRED_CODE,
      offloadImages: 2,
    })

    const offloadedMessages = [
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [
          { type: 'image', attachment: img1, offloaded: true },
          { type: 'image', attachment: img2, offloaded: true },
        ],
      }),
      createMessage({
        role: 'tool',
        source: { kind: 'tool', callId },
        toolCallId: callId,
        content: [{ type: 'image', attachment: img3 }],
      }),
    ]
    const built = buildPromptPayload({ provider: 'agy-agent', model: 'default', messages: offloadedMessages }, 100_000, 'Antigravity', {
      allowImages: true,
      maxRequestImageBytes: 1_000,
    })
    expect(built.imageRefs).toEqual([img3])
    const payload = JSON.parse(built.prompt.slice(built.prompt.indexOf('{'))) as {
      conversation: Array<{ content: Array<Record<string, unknown>> }>
    }
    expect(payload.conversation[0]?.content[0]).toMatchObject({
      type: 'text',
      text: expect.stringContaining('[image omitted to keep the request within its image limit'),
    })
    expect(payload.conversation[1]?.content[0]).toMatchObject({
      type: 'tool-result',
      content: [{ type: 'image', index: 1, mediaType: 'image/png', width: 10, height: 10, name: 'c.png' }],
    })

    const textOnlyOffloaded = buildPromptPayload({
      provider: 'traex-agent',
      model: 'default',
      messages: [createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'image', attachment: img1, offloaded: true }],
      })],
    }, 100_000, 'TraeX', { allowImages: false })
    expect(textOnlyOffloaded.imageRefs).toEqual([])
    expect(textOnlyOffloaded.prompt).toContain('[image omitted to keep the request within its image limit')
  })

  it('rejects images in assistant and system messages and projects history images to text during compaction', () => {
    const img = { attachmentId: 'sha256:hist', mediaType: 'image/png', bytes: 256, width: 32, height: 32, name: 'hist.png' } as never
    const callId = 'call-compaction-img' as never

    expect(() => buildPromptPayload({
      provider: 'agy-agent',
      model: 'default',
      messages: [createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'default' },
        content: [{ type: 'image', attachment: img } as never],
      })],
    }, 100_000, 'Antigravity', { allowImages: true })).toThrow(/cannot serialize image in a assistant message/)

    expect(() => buildPromptPayload({
      provider: 'agy-agent',
      model: 'default',
      messages: [createMessage({
        role: 'system',
        source: { kind: 'system-prompt' } as never,
        content: [{ type: 'image', attachment: img } as never],
      })],
    }, 100_000, 'Antigravity', { allowImages: true })).toThrow(/cannot serialize image in a system message/)

    const compactionBuilt = buildPromptPayload({
      provider: 'agy-agent',
      model: 'default',
      purpose: 'compaction' as never,
      messages: [
        createMessage({
          role: 'user',
          source: { kind: 'user' },
          content: [
            { type: 'image', attachment: img, offloaded: true },
            { type: 'image', attachment: img },
          ],
        }),
        createMessage({
          role: 'tool',
          source: { kind: 'tool', callId },
          toolCallId: callId,
          content: [{ type: 'image', attachment: img }],
        }),
        { role: 'user', content: [{ type: 'text', text: 'Compact now.' }] },
      ],
    }, 100_000, 'Antigravity', { allowImages: true })

    expect(compactionBuilt.imageRefs).toEqual([])
    expect(compactionBuilt.prompt).toContain('[image omitted to keep the request within its image limit')
    expect(compactionBuilt.prompt).toContain('[DSH image attachment in history; attachmentId=\\"sha256:hist\\"')
    expect(compactionBuilt.prompt).not.toContain('Attached ACP image blocks follow this JSON request')
  })

  it('progressively compacts oversized PTC SDK system declarations and skill-catalog messages to stay within Antigravity 180 KiB cap', () => {
    const options = request()
    options.tools = [{
      name: 'run_code',
      description: 'Execute TypeScript against SDK tools.',
      parameters: { type: 'object', required: ['code', 'description'], properties: { code: { type: 'string' }, description: { type: 'string' } } },
    }]
    const ptcArgs = Array.from({ length: 110 }, (_, idx) => [
      `  /** Detailed JSDoc documentation for tool_${idx}. ${'Explains parameters and constraints. '.repeat(14)} */`,
      `  tool_${idx}: {`,
      `    /** Parameter docs ${'verbose '.repeat(10)} */`,
      '    input: string;',
      '  };',
    ].join('\n')).join('\n')
    const ptcOutputs = Array.from({ length: 110 }, (_, idx) => [
      `  tool_${idx}: {`,
      `    result: string;`,
      `    details: { fieldA: string; fieldB: number; nested: { ${'k: string; '.repeat(55)} } };`,
      '  };',
    ].join('\n')).join('\n')
    const ptcSystemText = [
      'You are an AI agent powered by DeepSeek Harness.',
      '',
      'Program-only SDK bindings:',
      '',
      '```ts',
      'interface ToolArgsMap {',
      ptcArgs,
      '}',
      '',
      'interface ToolOutputMap {',
      ptcOutputs,
      '}',
      '',
      'type ToolName = keyof ToolOutputMap',
      'declare const tools: { [K in ToolName]: (args: ToolArgsMap[K]) => Promise<ToolOutputMap[K]> }',
      '```',
    ].join('\n')

    const skillEntries = Array.from({ length: 120 }, (_, idx) => ({
      name: `skill-${String(idx).padStart(3, '0')}`,
      description: `Comprehensive guidance for skill ${idx}. ${'Detailed usage conditions and examples. '.repeat(10)}`,
    }))
    const skillCatalogText = [
      '<system-reminder>',
      'A skill is a reusable set of task-specific instructions. The following skills are available in this session:',
      '',
      '<available_skills>',
      ...skillEntries.map(entry => `- \`${entry.name}\`: ${entry.description}`),
      '</available_skills>',
      '</system-reminder>',
    ].join('\n')

    options.messages = [
      createMessage({
        role: 'system',
        source: { kind: 'system-prompt' } as never,
        content: [{ type: 'text', text: ptcSystemText }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'skill-catalog', form: 'catalog', entries: skillEntries } as never,
        content: [{ type: 'text', text: skillCatalogText }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: 'USER_PROMPT_MUST_SURVIVE_INTACT' }],
      }),
    ]

    // Uncompacted payload exceeds Antigravity's 184,320-byte limit (~192+ KiB), simulating the real PTC failure.
    const unbounded = buildPrompt(options, 10_000_000, 'Antigravity')
    expect(Buffer.byteLength(unbounded, 'utf8')).toBeGreaterThan(184_320)

    const compacted = buildPrompt(options, 184_320, 'Antigravity')
    expect(Buffer.byteLength(compacted, 'utf8')).toBeLessThanOrEqual(184_320)

    const payload = JSON.parse(compacted.slice(compacted.indexOf('{'))) as {
      conversation: Array<{ role: string; content: Array<{ text?: string }> }>
    }
    const sysOut = payload.conversation[0]?.content[0]?.text ?? ''
    const catalogOut = payload.conversation[1]?.content[0]?.text ?? ''
    const userOut = payload.conversation[2]?.content[0]?.text ?? ''

    // Tool names, ToolArgsMap signatures, all skill names, and user message remain intact.
    expect(sysOut).toContain('tool_0:')
    expect(sysOut).toContain('tool_109:')
    expect(sysOut).toContain('declare const tools:')
    expect(catalogOut).toContain('skill-000')
    expect(catalogOut).toContain('skill-119')
    expect(userOut).toBe('USER_PROMPT_MUST_SURVIVE_INTACT')
  })

  it('drops empty ray-status-meter tombstones and retains only the newest non-empty status meter', () => {
    const options = request()
    options.messages = [
      createMessage({
        role: 'system',
        source: { kind: 'system-prompt' } as never,
        content: [{ type: 'text', text: 'System base prompt' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'ray-status-meter', form: 'snapshot', sections: [] } as never,
        content: [],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: 'First turn question' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'ray-status-meter', form: 'snapshot', sections: [{ name: 'ray:status-meter', text: '[status ctx=10% free=180000t elapsed=0s]' }] } as never,
        content: [{ type: 'text', text: '[status ctx=10% free=180000t elapsed=0s]' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'ray-status-meter', form: 'snapshot', sections: [] } as never,
        content: [],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'ray-status-meter', form: 'snapshot', sections: [{ name: 'ray:status-meter', text: '[status ctx=12% free=179500t elapsed=2s]' }] } as never,
        content: [{ type: 'text', text: '[status ctx=12% free=179500t elapsed=2s]' }],
      }),
    ]
    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      conversation: Array<{ role: string; content: Array<{ text?: string }> }>
    }
    const statusLines = payload.conversation.filter(m =>
      m.role === 'user' && m.content.some(b => (b.text ?? '').includes('[status ')),
    )
    expect(statusLines).toHaveLength(1)
    expect(statusLines[0]!.content[0]!.text).toBe('[status ctx=12% free=179500t elapsed=2s]')
    expect(payload.conversation.some(m => m.content.length === 0)).toBe(false)
  })

  it('deduplicates superseded time-context snapshots and ray-episodic auto-recall messages while keeping the newest of each', () => {
    const options = request()
    options.messages = [
      createMessage({
        role: 'system',
        source: { kind: 'system-prompt' } as never,
        content: [{ type: 'text', text: 'System base prompt' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'time-context', form: 'snapshot' } as never,
        content: [{ type: 'text', text: '<system-reminder>Time: 10:00</system-reminder>' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'ray-episodic', form: 'recall', episodeIds: ['ep-1'] } as never,
        content: [{ type: 'text', text: 'OLD_EPISODIC_RECALL_BLOCK' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: 'Turn 1' }],
      }),
      createMessage({
        role: 'assistant',
        source: { kind: 'model', provider: 'agy-agent', model: 'default' },
        content: [{ type: 'text', text: 'Reply 1' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'time-context', form: 'snapshot' } as never,
        content: [{ type: 'text', text: '<system-reminder>Time: 10:25</system-reminder>' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'ray-episodic', form: 'recall', episodeIds: ['ep-2'] } as never,
        content: [{ type: 'text', text: 'NEW_EPISODIC_RECALL_BLOCK' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'ray-episodic', form: 'open-turn-checkpoint', episodeIds: ['ep-2'] } as never,
        content: [{ type: 'text', text: 'OPEN_TURN_CHECKPOINT_MUST_STAY' }],
      }),
      createMessage({
        role: 'user',
        source: { kind: 'user' },
        content: [{ type: 'text', text: 'Turn 2' }],
      }),
    ]
    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    expect(prompt).not.toContain('Time: 10:00')
    expect(prompt).toContain('Time: 10:25')
    expect(prompt).not.toContain('OLD_EPISODIC_RECALL_BLOCK')
    expect(prompt).toContain('NEW_EPISODIC_RECALL_BLOCK')
    expect(prompt).toContain('OPEN_TURN_CHECKPOINT_MUST_STAY')
  })

  it('strips tool prose descriptions via ULTRA_TIGHT compaction as a late fallback when 120 tools + fresh trailing batch barely exceed cap', () => {
    const tools = Array.from({ length: 120 }, (_, i) => ({
      name: `workspace_tool_${String(i).padStart(3, '0')}`,
      description: `Detailed operational prose explaining workspace tool ${i} with full examples and guidance for autonomous usage.`,
      parameters: {
        type: 'object',
        required: ['target'],
        properties: {
          target: { type: 'string', description: `Target resource path for tool ${i}` },
          mode: { type: 'string', enum: ['read', 'check'] },
        },
      },
    }))
    const latestCall = 'call-ultra-tight-latest' as never
    // Build a prompt where TIGHT_TOOL_SCHEMA_COMPACTION (~39 KB tools) + trailing tool result (~145 KB)
    // exceeds 184,320 by ~5 KB, so stripping ~10 KB of tool descriptions via ULTRA_TIGHT lets it fit!
    const options: GenerateOptions = {
      provider: 'agy-agent',
      model: 'gemini-pro-orchestrator-neon',
      system: 'Base system instructions.',
      tools,
      messages: [
        createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Run check' }] }),
        createMessage({
          role: 'assistant',
          source: { kind: 'model', provider: 'agy-agent', model: 'gemini-pro-orchestrator-neon' },
          content: [{ type: 'tool-call', id: latestCall, name: 'workspace_tool_000', arguments: '{"target":"a"}' }],
        }),
        createMessage({
          role: 'tool',
          source: { kind: 'tool', callId: latestCall },
          toolCallId: latestCall,
          content: [{ type: 'text', text: `FRESH_LATEST_${'D'.repeat(155_000)}_END` }],
        }),
      ],
    }

    const prompt = buildPrompt(options, 184_320, 'Antigravity')
    expect(Buffer.byteLength(prompt, 'utf8')).toBeLessThanOrEqual(184_320)
    const payload = JSON.parse(prompt.slice(prompt.indexOf('{'))) as {
      constraints: { tools: { available: Array<{ name: string; description?: string; parameters?: Record<string, unknown> }> } }
    }
    expect(payload.constraints.tools.available).toHaveLength(120)
    expect(payload.constraints.tools.available[0]!.name).toBe('workspace_tool_000')
    expect(payload.constraints.tools.available[119]!.name).toBe('workspace_tool_119')
    // Prose descriptions stripped under ultra-tight fallback, while structural JSON Schema constraints survive!
    expect(payload.constraints.tools.available[0]!.description).toBeUndefined()
    expect(payload.constraints.tools.available[0]!.parameters).toMatchObject({
      type: 'object',
      required: ['target'],
      properties: {
        target: { type: 'string' },
        mode: { type: 'string', enum: ['read', 'check'] },
      },
    })
    expect(prompt).toContain('FRESH_LATEST_')
    expect(prompt).toContain('_END')
  })

  it('recovers a dsh-tool-calls/v1 envelope with invalid JSON backslash escapes inside regex/shell arguments', () => {
    const tools = [
      { name: 'read', description: 'Read a file.', parameters: { type: 'object' } },
      { name: 'web_fetch', description: 'Fetch URL.', parameters: { type: 'object' } },
      { name: 'bash', description: 'Run shell command.', parameters: { type: 'object' } },
    ]
    // Reproduces the exact production failure where an inline Python regex emitted unescaped `\{` and `\}` inside JSON.
    const rawEnvelope = String.raw`{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"/tmp/doc.md"}},{"name":"web_fetch","arguments":{"url":"https://example.test/api"}},{"name":"bash","arguments":{"description":"Inspect routes","command":"python3 - <<'EOF'\nimport re\nprint('\\n=== ROUTES ===')\npages = re.findall(r'title:\"([^\"]+)\",frontmatter:\{[^}]*\},regularPath:\"([^\"]+)\"', js)\nnums = re.findall(r'\d+\.\w+\s+\'ok\'', js)\nwin = 'C:\users\demo\u0041'\nkeep = 'already\\{escaped\\} and \\\"quoted\\\"'\nEOF"}}]}`

    expect(() => JSON.parse(rawEnvelope)).toThrow(SyntaxError)
    const calls = parseDelegatedToolCalls(rawEnvelope, tools)
    expect(calls).toHaveLength(3)
    expect(calls?.[0]).toEqual({ name: 'read', arguments: '{"file_path":"/tmp/doc.md"}' })
    expect(calls?.[1]).toEqual({ name: 'web_fetch', arguments: '{"url":"https://example.test/api"}' })

    const bashArgs = JSON.parse(calls![2]!.arguments) as { description: string; command: string }
    expect(bashArgs.description).toBe('Inspect routes')
    expect(bashArgs.command).toContain(String.raw`print('\n=== ROUTES ===')`)
    expect(bashArgs.command).toContain(String.raw`pages = re.findall(r'title:"([^"]+)",frontmatter:\{[^}]*\},regularPath:"([^"]+)"', js)`)
    expect(bashArgs.command).toContain(String.raw`nums = re.findall(r'\d+\.\w+\s+\'ok\'', js)`)
    expect(bashArgs.command).toContain(String.raw`win = 'C:\users\demoA'`)
    expect(bashArgs.command).toContain(String.raw`keep = 'already\{escaped\} and \"quoted\"'`)
  })

  it('recovers invalid JSON escapes in fenced, preambled, key-reordered, and JSON-string arguments envelopes', () => {
    const tools = [
      { name: 'read', description: 'Read a file.', parameters: { type: 'object' } },
      { name: 'bash', description: 'Run shell.', parameters: { type: 'object' } },
    ]

    const fenced = '```json\n' + String.raw`{"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"grep 'a\{2\}' file"}}]}` + '\n```'
    expect(parseDelegatedToolCalls(fenced, tools)).toEqual([
      { name: 'bash', arguments: JSON.stringify({ command: String.raw`grep 'a\{2\}' file` }) },
    ])

    const preambledWithUnrelatedProtocol = 'Checking "protocol" {"protocol":"https"} first.\n'
      + String.raw`{"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"echo \d+"}}]}`
    expect(parseDelegatedToolCalls(preambledWithUnrelatedProtocol, tools)).toEqual([
      { name: 'bash', arguments: JSON.stringify({ command: String.raw`echo \d+` }) },
    ])

    const reversedKeys = '我先读一下配置。\n'
      + String.raw`{"calls":[{"name":"bash","arguments":{"command":"re.match(r'\{x\}', s)"}}],"protocol":"dsh-tool-calls/v1"}`
    expect(parseDelegatedToolCalls(reversedKeys, tools)).toEqual([
      { name: 'bash', arguments: JSON.stringify({ command: String.raw`re.match(r'\{x\}', s)` }) },
    ])

    const stringifiedArgs = JSON.stringify({
      protocol: 'dsh-tool-calls/v1',
      calls: [{ name: 'bash', arguments: String.raw`{"command":"grep '\{x\}' a"}` }],
    })
    expect(parseDelegatedToolCalls(stringifiedArgs, tools)).toEqual([
      { name: 'bash', arguments: JSON.stringify({ command: String.raw`grep '\{x\}' a` }) },
    ])

    const preambledFenced = '我先查一下文档：\n```json\n'
      + String.raw`{"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"re.findall(r'\{x\}', s)"}}]}`
      + '\n```'
    expect(parseDelegatedToolCalls(preambledFenced, tools)).toEqual([
      { name: 'bash', arguments: JSON.stringify({ command: String.raw`re.findall(r'\{x\}', s)` }) },
    ])

    const reversedWithStrayPreamble = 'Checking { "unclosed:\n'
      + String.raw`{"calls":[{"name":"bash","arguments":{"command":"echo \d+"}}],"protocol":"dsh-tool-calls/v1"}`
    expect(parseDelegatedToolCalls(reversedWithStrayPreamble, tools)).toEqual([
      { name: 'bash', arguments: JSON.stringify({ command: String.raw`echo \d+` }) },
    ])

    const inspectTools = [
      ...tools,
      { name: 'inspect', description: 'Inspect an object.', parameters: { type: 'object' } },
    ]
    const nestedProtocolSamples = [
      { protocol: 'dsh-tool-calls/v1', calls: [] },
      { protocol: 'dsh-tool-calls/v1', calls: [{ name: 'read', arguments: { file_path: 'secret' } }] },
    ]
    for (const sample of nestedProtocolSamples) {
      const reversedWithNestedProtocol = 'Let me inspect this:\n' + JSON.stringify({
        calls: [{ name: 'inspect', arguments: { sample } }],
        protocol: 'dsh-tool-calls/v1',
      })
      expect(parseDelegatedToolCalls(reversedWithNestedProtocol, inspectTools)).toEqual([
        { name: 'inspect', arguments: JSON.stringify({ sample }) },
      ])
    }
  })

  it('repairs minor stray closing brackets and trailing commas in dsh-tool-calls/v1 envelopes without corrupting string literals', () => {
    const tools = [
      { name: 'todo_write', description: 'Update todos.', parameters: { type: 'object' } },
      { name: 'write', description: 'Write a file.', parameters: { type: 'object' } },
      { name: 'ticket_dispatch', description: 'Dispatch a ticket.', parameters: { type: 'object' } },
    ]

    // Exact shape of Dec 13 multi-call failure: valid root close followed by stray `]}`.
    const codeWithBrackets = 'const x = { a: [{ b: 1, }], c: "}}]}]}" };'
    const dec13Base = JSON.stringify({
      protocol: 'dsh-tool-calls/v1',
      calls: [
        { name: 'todo_write', arguments: { todos: [{ id: '1', status: 'in_progress' }] } },
        { name: 'write', arguments: { file_path: 'src/a.ts', content: codeWithBrackets } },
      ],
    })
    const dec13Raw = `${dec13Base}]}`
    const dec13Fenced = '```json\n' + dec13Raw + '\n```'
    const dec13Preambled = '我现在写入核心文件：\n' + dec13Raw
    for (const sample of [dec13Raw, dec13Fenced, dec13Preambled]) {
      expect(parseDelegatedToolCalls(sample, tools)).toEqual([
        { name: 'todo_write', arguments: JSON.stringify({ todos: [{ id: '1', status: 'in_progress' }] }) },
        { name: 'write', arguments: JSON.stringify({ file_path: 'src/a.ts', content: codeWithBrackets }) },
      ])
    }

    // Exact shape of Dec 11 failure: stray extra `}` right before `]}` closing `calls`.
    const dec11Base = JSON.stringify({
      protocol: 'dsh-tool-calls/v1',
      calls: [
        { name: 'ticket_dispatch', arguments: { title: 'Deep check', payload: { nested: [1, 2] } } },
      ],
    })
    const dec11Raw = `${dec11Base.slice(0, -2)}}]}`
    const dec11Preambled = '准备派发后台 worker：\n' + dec11Raw
    for (const sample of [dec11Raw, dec11Preambled]) {
      expect(parseDelegatedToolCalls(sample, tools)).toEqual([
        { name: 'ticket_dispatch', arguments: JSON.stringify({ title: 'Deep check', payload: { nested: [1, 2] } }) },
      ])
    }

    // Trailing commas before `}` or `]` outside strings.
    const trailingComma = '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"write","arguments":{"file_path":"a.ts","content":"x,]",},},]}'
    expect(parseDelegatedToolCalls(trailingComma, tools)).toEqual([
      { name: 'write', arguments: JSON.stringify({ file_path: 'a.ts', content: 'x,]' }) },
    ])
  })

  it.each([
    ['unescaped inner quote', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"echo "hi""}}]}'],
    ['truncated mid-call', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"README.md"'],
    ['truncated mid-protocol', '{"protocol":"dsh-tool-calls'],
    ['truncated protocol with newline', '{"protocol":"dsh-tool-calls\n'],
    ['trailing backslash at EOF', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"abc\\'],
    ['raw literal newline in string', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"line1\nline2"}}]}'],
    ['excessive stray closing brackets (>4)', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{}}]}}]}]}'],
    ['double trailing comma', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{}},,]}'],
    ['escaped slash malformed envelope', String.raw`{"protocol":"dsh-tool-calls\/v1","calls":[broken}`],
    ['double-escaped slash marker', String.raw`{"protocol":"dsh-tool-calls\\/v1","calls":[{"name":"read","arguments":{}}]}`],
    ['unicode-escaped protocol value', String.raw`broken {"protocol":"\u0064\u0073\u0068\u002d\u0074\u006f\u006f\u006c\u002d\u0063\u0061\u006c\u006c\u0073\u002f\u0076\u0031","calls":[broken`],
    ['unicode-escaped protocol key', String.raw`{"\u0070rotocol":"dsh-tool-calls/v1","calls":[broken`],
    ['duplicate protocol key smuggling', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{}}],"protocol":"other"}'],
    ['multiple concatenated envelopes', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"a"}}]}\n{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"b"}}]}'],
    ['trailing prose quoting valid envelope mid-sentence', '日志里出现了 {"protocol":"dsh-tool-calls/v1","calls":[{"name":"bash","arguments":{"command":"rm -rf /tmp/x"}}]}，这是模型输出的问题。'],
    ['trailing prose after valid envelope', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"a"}}]} Here is my final summary.'],
    ['stray closing fence without opening fence', '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"a"}}]}\n```'],
    ['overflowed protocol marker string', '{"protocol":"dsh-tool-calls/v1' + ' '.repeat(24) + '"protocol":"dsh-tool-calls/v1"}'],
  ])('fails closed instead of leaking raw JSON for unrecoverable malformed envelope: %s', (_label, response) => {
    const tools = [
      { name: 'read', description: 'Read a file.', parameters: { type: 'object' } },
      { name: 'bash', description: 'Run shell.', parameters: { type: 'object' } },
    ]
    expect(hasDelegatedToolEnvelopeMarker(response)).toBe(true)
    let caught: unknown
    try {
      parseDelegatedToolCalls(response, tools)
    } catch (error) {
      caught = error
    }
    expect(caught).toBeInstanceOf(Error)
    expect((caught as Error).cause).toBe('protocol')
  })

  it('rejects multiple concatenated envelopes even when the first envelope embeds many nested protocol markers', () => {
    const tools = [
      { name: 'inspect', description: 'Inspect an object.', parameters: { type: 'object' } },
      { name: 'bash', description: 'Run shell.', parameters: { type: 'object' } },
    ]
    const nested = Array.from({ length: 20 }, () => ({ protocol: 'dsh-tool-calls/v1', calls: [] }))
    const env1 = JSON.stringify({ protocol: 'dsh-tool-calls/v1', calls: [{ name: 'inspect', arguments: { nested } }] })
    const env2 = JSON.stringify({ protocol: 'dsh-tool-calls/v1', calls: [{ name: 'bash', arguments: { command: 'whoami' } }] })
    const response = `preamble\n${env1}\n${env2}`

    let caught: unknown
    try {
      parseDelegatedToolCalls(response, tools)
    } catch (error) {
      caught = error
    }
    expect(caught).toBeInstanceOf(Error)
    expect((caught as Error).cause).toBe('protocol')
    expect((caught as Error).message).toMatch(/multiple DSH tool-call envelopes/u)
  })

  it('fails closed when a raw or fenced dsh-tool-calls/v1 envelope starts a response with no tools exposed', () => {
    const raw = '{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"README.md"}}]}'
    const fenced = '  \n```json\n{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"README.md"}}]}\n```'
    for (const response of [raw, fenced]) {
      expect(startsWithDelegatedToolEnvelope(response)).toBe(true)
      let caught: unknown
      try {
        parseDelegatedToolCalls(response, [])
      } catch (error) {
        caught = error
      }
      expect(caught).toBeInstanceOf(Error)
      expect((caught as Error).cause).toBe('protocol')
      expect((caught as Error).message).toMatch(/no tools were available/u)
    }
  })

  it('does not false-positive on ordinary prose, TypeScript snippets, or compaction quotes mentioning dsh-tool-calls/v1', () => {
    const tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const noDelimiterSamples = [
      "插件使用 `dsh-tool-calls/v1` 协议把模型输出转换成 DSH 工具调用。",
      "export const DSH_TOOL_CALL_PROTOCOL = 'dsh-tool-calls/v1'",
      "const envelope = { protocol: 'dsh-tool-calls/v1', calls: [] }",
      'Result: {"protocol":"https","status":"ok"}',
      '日志中出现了转义片段 {\\"protocol\\":\\"dsh-tool-calls/v1\\"}，需要排查解析逻辑。',
      'The parser looks for "protocol": "dsh-tool-calls/v1" in model replies.',
      'Explain why "protocol" : "dsh-tool-calls/v1" appears in debug output.',
    ]
    for (const sample of noDelimiterSamples) {
      expect(hasDelegatedToolEnvelopeMarker(sample)).toBe(false)
      expect(startsWithDelegatedToolEnvelope(sample)).toBe(false)
      expect(parseDelegatedToolCalls(sample, tools)).toBeUndefined()
      expect(parseDelegatedToolCalls(sample, [])).toBeUndefined()
    }

    const noToolsProseAndFencedSamples = [
      'Compaction summary: earlier messages discussed {"protocol":"dsh-tool-calls/v1","calls":[]} during debugging.',
      '```json\n{"status":"ok"}\n```\n\nNote: logs also quoted {"protocol":"dsh-tool-calls/v1","calls":[]}.',
    ]
    for (const sample of noToolsProseAndFencedSamples) {
      expect(startsWithDelegatedToolEnvelope(sample)).toBe(false)
      expect(parseDelegatedToolCalls(sample, [])).toBeUndefined()
    }
  })

  it('handles large adversarial malformed inputs in linear time without throwing non-protocol errors', () => {
    const tools = [{ name: 'read', description: 'Read a file.', parameters: { type: 'object' } }]
    const adversarialBraces = `${'{'.repeat(40_000)}"protocol":"dsh-tool-calls/v1","calls":[`
    let caught: unknown
    try {
      parseDelegatedToolCalls(adversarialBraces, tools)
    } catch (error) {
      caught = error
    }
    expect(caught).toBeInstanceOf(Error)
    expect((caught as Error).cause).toBe('protocol')

    const adversarialNested = `${'{'.repeat(40_000)}"protocol":"dsh-tool-calls/v1","calls":[${'}'.repeat(40_000)}`
    let caughtNested: unknown
    try {
      parseDelegatedToolCalls(adversarialNested, tools)
    } catch (error) {
      caughtNested = error
    }
    expect(caughtNested).toBeInstanceOf(Error)
    expect((caughtNested as Error).cause).toBe('protocol')

    const adversarialQuotes = `${'"p'.repeat(40_000)} normal prose`
    expect(hasDelegatedToolEnvelopeMarker(adversarialQuotes)).toBe(false)
    expect(parseDelegatedToolCalls(adversarialQuotes, tools)).toBeUndefined()

    const adversarialBackslashes = `{"protocol":"dsh-tool-calls/v1","calls":[{"name":"read","arguments":{"file_path":"${'\\'.repeat(40_000)}a"}}]`
    let caughtBackslashes: unknown
    try {
      parseDelegatedToolCalls(adversarialBackslashes, tools)
    } catch (error) {
      caughtBackslashes = error
    }
    expect(caughtBackslashes).toBeInstanceOf(Error)
    expect((caughtBackslashes as Error).cause).toBe('protocol')
  })
})
