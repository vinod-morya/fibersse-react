/**
 * Tab leadership via BroadcastChannel.
 *
 * One tab holds the actual EventSource ("leader"). All other tabs ("followers")
 * receive events relayed over BroadcastChannel. When the leader closes, the
 * fastest follower to responds becomes the new leader.
 *
 * Result: N open tabs → 1 server connection (was N).
 *
 * Falls back gracefully when BroadcastChannel is unavailable (SSR, private
 * browsing on some browsers, old Safari) — every tab opens its own connection
 * ("solo" mode).
 */

export type TabRole = "leader" | "follower" | "solo";

export interface TabMessage {
  type:
    | "leader-heartbeat"    // leader → followers: "I'm alive"
    | "leader-resign"       // leader → followers: "I'm closing, elect now"
    | "claim-leadership"    // candidate → all: "I'm the new leader"
    | "sse-event"           // leader → followers: relay a parsed SSE event
    | "sse-connected"       // leader → followers: connected event payload
    | "sse-disconnected";   // leader → followers: connection dropped
  channelKey: string;       // namespace so multiple hub instances don't collide
  payload?: unknown;
}

export interface TabLeaderCallbacks {
  onBecomeLeader: () => void;
  onBecomeFollower: () => void;
  onRelayedEvent: (type: string, data: unknown) => void;
  onRelayedConnected: (data: unknown) => void;
  onRelayedDisconnected: () => void;
}

export interface TabLeaderConfig {
  /** How often the leader sends a heartbeat to followers (ms). Default: 2000. */
  heartbeatIntervalMs?: number;
  /** How long a follower waits without a heartbeat before claiming leadership (ms). Default: 5000. */
  leaderTimeoutMs?: number;
  /** Max random jitter delay when racing to claim after leader-resign (ms). Default: 200. */
  claimDelayMs?: number;
  /** Optional observability callback fired on every role transition. */
  onRoleChange?: (role: TabRole) => void;
}

const DEFAULT_HEARTBEAT_MS = 2000;
const DEFAULT_LEADER_TIMEOUT_MS = 5000;
const DEFAULT_CLAIM_DELAY_MS = 200;

export class TabLeaderCoordinator {
  private channel: BroadcastChannel | null = null;
  private role: TabRole = "solo";
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private leaderTimeoutTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly channelKey: string;
  private readonly callbacks: TabLeaderCallbacks;
  private readonly cfg: Required<TabLeaderConfig>;
  private closed = false;
  // Pending-claim guard: true between claimLeadership() and the first
  // confirmation tick. Prevents onBecomeLeader() from firing twice if
  // two tabs race and we receive our own claim-leadership echo.
  private claimPending = false;

  constructor(channelKey: string, callbacks: TabLeaderCallbacks, config: TabLeaderConfig = {}) {
    this.channelKey = channelKey;
    this.callbacks = callbacks;
    this.cfg = {
      heartbeatIntervalMs: config.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_MS,
      leaderTimeoutMs: config.leaderTimeoutMs ?? DEFAULT_LEADER_TIMEOUT_MS,
      claimDelayMs: config.claimDelayMs ?? DEFAULT_CLAIM_DELAY_MS,
      onRoleChange: config.onRoleChange ?? (() => undefined),
    };
  }

  /**
   * Start coordination. Returns the initial role.
   * If BroadcastChannel is unavailable, always returns "solo".
   */
  start(): TabRole {
    // BroadcastChannel can exist but throw in some Safari private modes —
    // wrap in try/catch rather than just typeof-check.
    try {
      if (typeof BroadcastChannel === "undefined") throw new Error("unavailable");
      this.channel = new BroadcastChannel(`fibersse:${this.channelKey}`);
    } catch {
      this.role = "solo";
      return "solo";
    }

    this.channel.onmessage = (e: MessageEvent<TabMessage>) => this.handleMessage(e.data);

    // Race to claim leadership. If another tab already holds it we'll receive
    // their heartbeat within leaderTimeoutMs and back off to follower.
    this.claimLeadership();
    return this.role;
  }

  getRole(): TabRole {
    return this.role;
  }

  /** Leader calls this to relay a parsed SSE event to all follower tabs. */
  relayEvent(type: string, data: unknown): void {
    this.broadcast({ type: "sse-event", channelKey: this.channelKey, payload: { type, data } });
  }

  /** Leader calls this when its SSE connection is established. */
  relayConnected(data: unknown): void {
    this.broadcast({ type: "sse-connected", channelKey: this.channelKey, payload: data });
  }

  /** Leader calls this when its SSE connection drops. */
  relayDisconnected(): void {
    this.broadcast({ type: "sse-disconnected", channelKey: this.channelKey });
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.clearTimers();
    // Broadcast resign BEFORE closing the channel so followers receive it.
    if (this.role === "leader") {
      this.broadcast({ type: "leader-resign", channelKey: this.channelKey });
    }
    this.channel?.close();
    this.channel = null;
  }

  // ── Private ────────────────────────────────────────────────────────────────

  private claimLeadership(): void {
    this.role = "leader";
    this.claimPending = true;
    this.broadcast({ type: "claim-leadership", channelKey: this.channelKey });
    this.startHeartbeat();
    // Delay onBecomeLeader by one microtask tick so that if our own
    // claim-leadership message bounces back (same-tab BroadcastChannel echo
    // in some browsers), we've already exited claimPending before it fires.
    Promise.resolve().then(() => {
      if (!this.closed && this.role === "leader") {
        this.claimPending = false;
        this.cfg.onRoleChange("leader");
        this.callbacks.onBecomeLeader();
      }
    });
  }

  private becomeFollower(): void {
    if (this.role === "leader") {
      this.clearTimers();
    }
    this.claimPending = false;
    this.role = "follower";
    this.resetLeaderTimeout();
    this.cfg.onRoleChange("follower");
    this.callbacks.onBecomeFollower();
  }

  private handleMessage(msg: TabMessage): void {
    if (msg.channelKey !== this.channelKey) return;

    switch (msg.type) {
      case "claim-leadership":
        // Another tab claimed leadership.
        if (this.role === "leader" || this.claimPending) {
          // Two tabs raced simultaneously. Back off unconditionally —
          // the tab that sent this message wins.
          this.clearTimers();
          this.claimPending = false;
          this.role = "follower";
          this.cfg.onRoleChange("follower");
          this.callbacks.onBecomeFollower();
        }
        this.resetLeaderTimeout();
        break;

      case "leader-heartbeat":
        if (this.role === "follower") {
          this.resetLeaderTimeout();
        }
        break;

      case "leader-resign":
        // Leader is leaving — race to claim with random jitter.
        this.clearLeaderTimeout();
        setTimeout(
          () => { if (!this.closed) this.claimLeadership(); },
          Math.random() * this.cfg.claimDelayMs,
        );
        break;

      case "sse-event": {
        // Relay to follower tabs. Previously skipped when this tab itself was
        // hidden ("battery save") — but a hidden/backgrounded tab is exactly
        // when a notification (chat ping, incoming-call ring) matters most,
        // and the cost saved was a JS callback, not a network connection.
        // Silently dropping it there is the same deafness bug as closing the
        // leader's EventSource on hidden (see connection-manager.ts).
        if (this.role === "follower") {
          const { type, data } = msg.payload as { type: string; data: unknown };
          this.callbacks.onRelayedEvent(type, data);
        }
        break;
      }

      case "sse-connected":
        if (this.role === "follower") {
          this.callbacks.onRelayedConnected(msg.payload);
        }
        break;

      case "sse-disconnected":
        if (this.role === "follower") {
          this.callbacks.onRelayedDisconnected();
        }
        break;
    }
  }

  private startHeartbeat(): void {
    this.heartbeatTimer = setInterval(() => {
      if (!this.closed && this.role === "leader") {
        this.broadcast({ type: "leader-heartbeat", channelKey: this.channelKey });
      }
    }, this.cfg.heartbeatIntervalMs);
  }

  private resetLeaderTimeout(): void {
    this.clearLeaderTimeout();
    this.leaderTimeoutTimer = setTimeout(() => {
      if (!this.closed && this.role === "follower") {
        this.claimLeadership();
      }
    }, this.cfg.leaderTimeoutMs);
  }

  private clearLeaderTimeout(): void {
    if (this.leaderTimeoutTimer) {
      clearTimeout(this.leaderTimeoutTimer);
      this.leaderTimeoutTimer = null;
    }
  }

  private clearTimers(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.clearLeaderTimeout();
  }

  private broadcast(msg: TabMessage): void {
    try {
      this.channel?.postMessage(msg);
    } catch {
      // Channel may be closed or unavailable during teardown — ignore.
    }
  }

}
