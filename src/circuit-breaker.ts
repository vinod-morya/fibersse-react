/**
 * Three-state circuit breaker for SSE ticket/connection endpoints.
 *
 * States:
 *   CLOSED   → normal operation, requests pass through
 *   OPEN     → endpoint deemed dead, requests blocked immediately
 *   HALF_OPEN → one probe attempt allowed to test recovery
 *
 * Opens on:
 *   - authFailureThreshold consecutive 4xx responses (default 3)
 *     4xx won't fix themselves with retries — stop immediately.
 *   - connectionFailureThreshold consecutive failures within windowMs (default 5 in 60s)
 *
 * Resets:
 *   - On any successful connection (back to CLOSED)
 *   - After resetTimeoutMs (default 60s) → moves to HALF_OPEN for one probe
 */

export type CircuitState = "CLOSED" | "OPEN" | "HALF_OPEN";

export interface CircuitBreakerConfig {
  /** Consecutive 4xx auth failures before opening. Default: 3. */
  authFailureThreshold?: number;
  /** Consecutive connection failures before opening. Default: 5. */
  connectionFailureThreshold?: number;
  /** Window in ms to count connection failures. Default: 60000. */
  windowMs?: number;
  /** How long to stay OPEN before moving to HALF_OPEN for a probe. Default: 60000. */
  resetTimeoutMs?: number;
  /** Called when state changes — useful for debug/metrics. */
  onStateChange?: (state: CircuitState, reason: string) => void;
}

interface FailureWindow {
  timestamps: number[];
  windowMs: number;
}

function pruneWindow(w: FailureWindow): void {
  const cutoff = Date.now() - w.windowMs;
  w.timestamps = w.timestamps.filter((t) => t >= cutoff);
}

export class CircuitBreaker {
  private state: CircuitState = "CLOSED";
  private consecutiveAuthFailures = 0;
  private connectionWindow: FailureWindow;
  private openedAt: number | null = null;
  private readonly cfg: Required<CircuitBreakerConfig>;

  constructor(config: CircuitBreakerConfig = {}) {
    this.cfg = {
      authFailureThreshold: config.authFailureThreshold ?? 3,
      connectionFailureThreshold: config.connectionFailureThreshold ?? 5,
      windowMs: config.windowMs ?? 60_000,
      resetTimeoutMs: config.resetTimeoutMs ?? 60_000,
      onStateChange: config.onStateChange ?? (() => undefined),
    };
    this.connectionWindow = { timestamps: [], windowMs: this.cfg.windowMs };
  }

  /** Returns true if the caller is allowed to attempt a connection. */
  canAttempt(): boolean {
    if (this.state === "CLOSED") return true;
    if (this.state === "HALF_OPEN") return true; // one probe allowed
    // OPEN — check if reset timeout has elapsed
    if (this.openedAt !== null && Date.now() - this.openedAt >= this.cfg.resetTimeoutMs) {
      this.transition("HALF_OPEN", "reset timeout elapsed");
      return true;
    }
    return false;
  }

  /** Call when a connection (or ticket fetch) succeeds. */
  recordSuccess(): void {
    this.consecutiveAuthFailures = 0;
    this.connectionWindow.timestamps = [];
    this.openedAt = null;
    if (this.state !== "CLOSED") {
      this.transition("CLOSED", "connection succeeded");
    }
  }

  /**
   * Call when a ticket fetch returns a 4xx (auth failure).
   * These should not be retried exponentially — open immediately at threshold.
   */
  recordAuthFailure(): void {
    this.consecutiveAuthFailures++;
    if (
      this.state === "CLOSED" &&
      this.consecutiveAuthFailures >= this.cfg.authFailureThreshold
    ) {
      this.open("auth failure threshold reached");
    } else if (this.state === "HALF_OPEN") {
      // Probe failed — re-open
      this.open("probe failed (auth)");
    }
  }

  /**
   * Call when a connection attempt fails for non-auth reasons
   * (network error, 5xx, EventSource error).
   */
  recordConnectionFailure(): void {
    this.consecutiveAuthFailures = 0; // auth streak broken by non-auth error
    pruneWindow(this.connectionWindow);
    this.connectionWindow.timestamps.push(Date.now());

    if (
      this.state === "CLOSED" &&
      this.connectionWindow.timestamps.length >= this.cfg.connectionFailureThreshold
    ) {
      this.open("connection failure threshold reached");
    } else if (this.state === "HALF_OPEN") {
      this.open("probe failed (connection)");
    }
  }

  getState(): CircuitState {
    return this.state;
  }

  /** How many ms until the circuit moves to HALF_OPEN (or 0 if already open/ready). */
  msUntilProbe(): number {
    if (this.state !== "OPEN" || this.openedAt === null) return 0;
    const elapsed = Date.now() - this.openedAt;
    return Math.max(0, this.cfg.resetTimeoutMs - elapsed);
  }

  private open(reason: string): void {
    this.openedAt = Date.now();
    this.transition("OPEN", reason);
  }

  private transition(next: CircuitState, reason: string): void {
    if (this.state === next) return;
    this.state = next;
    this.cfg.onStateChange(next, reason);
  }
}
