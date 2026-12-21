import { chmodSync, mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

export const AGY_DSH_RELAY_AGENT_NAME = 'dsh-relay' as const

export interface AgyRelayAgentDir {
  readonly dir: string
  readonly agentName: typeof AGY_DSH_RELAY_AGENT_NAME
  cleanup(): void
}

const RELAY_AGENT_MARKDOWN = [
  '---',
  `name: ${AGY_DSH_RELAY_AGENT_NAME}`,
  'description: DeepSeek Harness model relay without built-in workspace tools',
  'excludeDefaultComponents: true',
  'inheritMcp: false',
  '---',
  'You are the model backend for DeepSeek Harness (DSH).',
  'You have no built-in file, terminal, browser, or subagent tools.',
  'Never enter plan mode or invoke non-DSH tools.',
  'Only invoke declared DSH tools on MCP server "dsh" via `call_mcp_tool` when needed and authorized by the DSH instructions and conversation context.',
  '',
].join('\n')

function canonicalTmpBase(): string {
  const base = tmpdir()
  try {
    return realpathSync(base)
  } catch {
    return base
  }
}

/**
 * Create an isolated, read-only-intended ephemeral directory containing only
 * `.agents/agents/dsh-relay/agent.md` (`excludeDefaultComponents: true`, `inheritMcp: false`).
 * Placed under canonical `tmpdir()` so macOS Seatbelt and Linux `bwrap` (`--chdir` + `--ro-bind`)
 * can read it without ever touching `~/.gemini/config/agents/` or any user workspace.
 */
export function createAgyRelayAgentDir(): AgyRelayAgentDir {
  const dir = mkdtempSync(join(canonicalTmpBase(), 'dsh-agy-agent-'))
  try {
    try {
      chmodSync(dir, 0o700)
    } catch {
      // Best-effort on platforms that ignore POSIX modes.
    }
    const agentFolder = join(dir, '.agents', 'agents', AGY_DSH_RELAY_AGENT_NAME)
    mkdirSync(agentFolder, { recursive: true })
    writeFileSync(join(agentFolder, 'agent.md'), RELAY_AGENT_MARKDOWN, { encoding: 'utf8', mode: 0o600 })
  } catch (error) {
    try {
      rmSync(dir, { recursive: true, force: true })
    } catch {}
    throw error
  }

  let cleaned = false
  return {
    dir,
    agentName: AGY_DSH_RELAY_AGENT_NAME,
    cleanup(): void {
      if (cleaned) return
      cleaned = true
      try {
        rmSync(dir, { recursive: true, force: true })
      } catch {
        // Best-effort cleanup during shutdown.
      }
    },
  }
}
