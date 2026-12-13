/**
 * Active-execution deadline that pauses its countdown while the foreground turn is parked waiting
 * on human input (such as `ask_user_question`). Active runtime still respects the exact configured
 * `budgetMs`, while human reply latency does not consume the task execution budget.
 */
export class PausableTaskDeadline {
  private accumulatedActiveMs = 0
  private runningSince: number | undefined
  private readonly pauseTokens = new Set<string>()
  private timer: ReturnType<typeof setTimeout> | undefined
  private expired = false
  private disposed = false

  constructor(
    private readonly budgetMs: number,
    private readonly onExpire: () => void,
    private readonly now: () => number = Date.now,
  ) {
    this.startRunning()
  }

  activeElapsedMs(): number {
    if (this.runningSince === undefined) return this.accumulatedActiveMs
    return this.accumulatedActiveMs + Math.max(0, this.now() - this.runningSince)
  }

  isPaused(): boolean {
    return this.pauseTokens.size > 0
  }

  pause(token: string): void {
    if (this.disposed || this.expired) return
    const wasRunning = this.pauseTokens.size === 0
    this.pauseTokens.add(token)
    if (!wasRunning) return
    if (this.runningSince !== undefined) {
      this.accumulatedActiveMs += Math.max(0, this.now() - this.runningSince)
      this.runningSince = undefined
    }
    this.clearTimer()
  }

  resume(token: string): void {
    if (this.disposed || this.expired) return
    if (!this.pauseTokens.delete(token)) return
    if (this.pauseTokens.size === 0) {
      this.startRunning()
    }
  }

  resumeAll(): void {
    if (this.disposed || this.expired) return
    if (this.pauseTokens.size === 0) return
    this.pauseTokens.clear()
    this.startRunning()
  }

  dispose(): void {
    this.disposed = true
    this.pauseTokens.clear()
    this.clearTimer()
  }

  private startRunning(): void {
    if (this.disposed || this.expired || this.pauseTokens.size > 0) return
    const remaining = this.budgetMs - this.accumulatedActiveMs
    if (remaining <= 0) {
      this.fireExpired()
      return
    }
    this.runningSince = this.now()
    this.clearTimer()
    this.timer = setTimeout(() => {
      this.fireExpired()
    }, remaining)
    this.timer.unref?.()
  }

  private fireExpired(): void {
    if (this.disposed || this.expired || this.pauseTokens.size > 0) return
    this.accumulatedActiveMs = Math.max(this.accumulatedActiveMs, this.budgetMs)
    this.runningSince = undefined
    this.clearTimer()
    this.expired = true
    this.onExpire()
  }

  private clearTimer(): void {
    if (this.timer !== undefined) {
      clearTimeout(this.timer)
      this.timer = undefined
    }
  }
}
