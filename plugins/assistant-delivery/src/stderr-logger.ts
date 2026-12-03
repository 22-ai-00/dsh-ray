import { Logger, type Context, type Exporter, type Message } from '@deepseek-ai/cordis'

const STDERR_EXPORTER_INSTALLED = Symbol.for('dsh-ray.stderr-diagnostic-exporter')

function stripControlChars(value: string): string {
  let out = ''
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i)
    if (code === 0x09 || code === 0x0a || (code >= 0x20 && code !== 0x7f)) {
      out += value[i]
    }
  }
  return out
}

export interface DiagnosticStderrExporterOptions {
  /** Custom sink for formatted lines; defaults to `process.stderr.write`. */
  readonly write?: (line: string) => void
  /** Install even when `profileContext` is absent (for unit tests). */
  readonly force?: boolean
}

/**
 * Redact secrets, tokens, keys, and URL credentials from runtime diagnostic log
 * lines before writing to stderr/journald, while preserving local paths useful
 * for operator troubleshooting.
 */
export function redactDiagnosticSecrets(value: string): string {
  return stripControlChars(
    value
      .replace(/-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-]*PRIVATE KEY-----|$)/giu, '[REDACTED_KEY]')
      .replace(/\b([a-z][a-z0-9+.-]*:\/\/)[^/\s@]+@/giu, '$1[REDACTED]@')
      .replace(/([?&](?:token|api[_-]?key|key|secret|password|passwd|access[_-]?token|auth)=)[^&\s#]+/giu, '$1[REDACTED]')
      .replace(/\b((?:proxy-)?authorization\s*[:=]\s*)(?:basic|bearer)\s+[^\s,;]+/giu, '$1[REDACTED]')
      .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]{4,}(?=$|[^A-Za-z0-9._~+/=-])/giu, 'Bearer [REDACTED]')
      .replace(/(["']?(?:proxy[_-]?)?(?:api[_-]?key|access[_-]?key|private[_-]?key|auth(?:orization)?|bearer|credentials?|passwd|password|secret|session[_-]?(?:id|token)|token)["']?\s*[:=]\s*)(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;}\]]+)/giu, '$1[REDACTED]')
      .replace(/(?:^|(?<=[^A-Za-z0-9]))(?:github_pat_[A-Za-z0-9_]{12,}|gh[pousr]_[A-Za-z0-9]{12,}|(?:sk|xai|pk)[-_][A-Za-z0-9_-]{8,}|xox[bpoa]-[A-Za-z0-9-]{8,}|eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,})(?=$|[^A-Za-z0-9_-])/gu, '[REDACTED]')
      .replace(/\r\n?/gu, '\n'),
  )
}

/**
 * Attach a Cordis-effect-owned `warn`/`error` exporter to `ctx.logger` so
 * headless DSH profiles (which do not mount `cordis-plugin-logger-console`)
 * emit runtime warnings and errors to `stderr`, making them visible in Linux
 * `journalctl` / `dsh-ray logs` and macOS/Windows `*-host.error.log`.
 *
 * Deduplicated per `LoggerService` via a well-known symbol and automatically
 * unregistered when `ctx` disposes.
 */
export function installDiagnosticStderrExporter(
  ctx: Context,
  options: DiagnosticStderrExporterOptions = {},
): (() => void) | undefined {
  if (options.force !== true && ctx.get('profileContext' as never) === undefined) return undefined
  const logger = ctx.logger as unknown as {
    exporters?: Map<number, object>
    exporter?: (exporter: Exporter) => () => void
  }
  if (typeof logger?.exporter !== 'function') return undefined
  if (logger.exporters instanceof Map) {
    for (const existing of logger.exporters.values()) {
      if ((existing as Record<symbol, unknown>)[STDERR_EXPORTER_INSTALLED] === true) {
        return undefined
      }
    }
  }
  const write = options.write ?? ((line: string) => {
    try { process.stderr.write(line) } catch {}
  })
  const exporter: Exporter & Record<symbol, unknown> = {
    [STDERR_EXPORTER_INSTALLED]: true,
    colors: false,
    maxLength: 2048,
    // Cordis levels: error = 0, warn = 1, info = 2, debug = 3.
    levels: { default: 1 },
    export(message: Message): void {
      if (message.type !== 'warn' && message.type !== 'error') return
      try {
        const formatted = Logger.format(this, message)
        const sanitized = redactDiagnosticSecrets(formatted)
        const ts = Number.isFinite(message.ts) ? new Date(message.ts).toISOString() : new Date().toISOString()
        const severity = message.type === 'error' ? 'ERROR' : 'WARN'
        const scope = typeof message.name === 'string' && message.name.length > 0
          ? stripControlChars(message.name)
          : 'dsh'
        write(`[${ts}] [${severity}] [${scope}] ${sanitized}\n`)
      } catch {
        // Never allow diagnostic logging failures to disrupt runtime execution.
      }
    },
  }
  const dispose = logger.exporter(exporter)
  return () => {
    try { dispose() } catch {}
  }
}
