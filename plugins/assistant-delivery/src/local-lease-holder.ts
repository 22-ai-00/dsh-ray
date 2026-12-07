import { randomUUID } from 'node:crypto'
import { readFileSync } from 'node:fs'

const LINUX_PROC_STAT_STARTTIME_INDEX = 19
const LOCAL_PID_HOLDER_PATTERN = /^delivery-session-pid(\d+)(?:-t(\d+))?-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu
const LEGACY_LOCAL_HOLDER_PATTERN = /^delivery-session-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu

function parseLinuxProcessStartToken(statText: string): string | undefined {
  const lastParen = statText.lastIndexOf(') ')
  if (lastParen < 0) return undefined
  const fields = statText.slice(lastParen + 2).trim().split(/\s+/u)
  const token = fields[LINUX_PROC_STAT_STARTTIME_INDEX]
  return token !== undefined && /^\d+$/u.test(token) ? token : undefined
}

function readOwnLinuxProcessStartToken(): string | undefined {
  if (process.platform !== 'linux') return undefined
  try {
    return parseLinuxProcessStartToken(readFileSync('/proc/self/stat', 'utf8'))
  } catch {
    return undefined
  }
}

const LOCAL_PROCESS_START_TOKEN = readOwnLinuxProcessStartToken()

export function createLocalSessionLeaseHolderId(): string {
  const startSuffix = LOCAL_PROCESS_START_TOKEN !== undefined ? `-t${LOCAL_PROCESS_START_TOKEN}` : ''
  return `delivery-session-pid${process.pid}${startSuffix}-${randomUUID()}`
}

export function isLegacyLocalDeliveryHolderId(holderId: string): boolean {
  return LEGACY_LOCAL_HOLDER_PATTERN.test(holderId)
}

/**
 * Returns `true` only when a local PID-tagged lease holder belongs to a different
 * OS process that is provably no longer alive (exited or PID recycled).
 * Non-PID holder IDs and the current live process always return `false`.
 */
export function isLocalSessionLeaseHolderDead(holderId: string): boolean {
  const match = LOCAL_PID_HOLDER_PATTERN.exec(holderId)
  if (match === null) return false
  const pid = Number(match[1])
  const recordedStart = match[2]
  if (!Number.isSafeInteger(pid) || pid <= 0 || pid === process.pid) return false

  if (process.platform === 'linux' && recordedStart !== undefined) {
    try {
      const currentStart = parseLinuxProcessStartToken(readFileSync(`/proc/${pid}/stat`, 'utf8'))
      if (currentStart !== undefined) return currentStart !== recordedStart
    } catch (error) {
      const code = (error as NodeJS.ErrnoException | undefined)?.code
      if (code === 'ENOENT' || code === 'ESRCH') return true
    }
  }

  try {
    process.kill(pid, 0)
    return false
  } catch (error) {
    const code = (error as NodeJS.ErrnoException | undefined)?.code
    return code === 'ESRCH'
  }
}
