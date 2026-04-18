/**
 * Tab leadership via BroadcastChannel.
 *
 * One tab holds the actual EventSource ("leader"). All other tabs ("followers")
 * receive events relayed over BroadcastChannel. When the leader closes, the
 * fastest follower to respond becomes the new leader.
 *
 * Result: N open tabs → 1 server connection (was N).
 *
 * Falls back gracefully when BroadcastChannel is unavailable (SSR, private
 * browsing on some browsers, old Safari) — every tab opens its own connection.
 */

export type TabRole = "leader" | "follower" | "solo";

export interface TabMessage {
  type:
    | "leader-heartbeat"   // leader → followers: "I'm alive"
    | "leader-resign"      // leader → followers: "I'm closing, elect now"
    | "claim-leadership"   // candidate → all: "I'm the new leader"
    | "sse-event"          // leader → followers: relay a parsed SSE event
    | "sse-connected"      // leader → followers: connected event payload
    | "sse-disconnected";  // leader → followers: connection dropped
  channelKey: string;      // namespace key so multiple hub instances don't collide
  payload?: unknown;
}

export interface TabLeaderCallbacks {
  onBecomeLeader: () => void;
  onBecomeFollower: () => void;
  onRelayedEvent: (type: string, data: unknown) => void;
  onRelayedConnected: (data: unknown) => void;
  onRelayedDisconnected: () => void;
}

const HEARTBEAT_INTERVAL_MS = 2000;
const LEADER_TIMEOUT_MS = 5000; // follower waits this long before claiming

export class TabLeaderCoordinator {
  private channel: BroadcastChannel | null = null;
  private role: TabRole = "solo";
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private leaderTimeoutTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly channelKey: string;
  private readonly callbacks: TabLeaderCallbacks;
  private closed = false;

  constructor(channelKey: string, callbacks: TabLeaderCallbacks) {
    this.channelKey = channelKey;
    this.callbacks = callbacks;
  }

  /**
   * Start coordination. Returns the initial role — call this once on mount.
   * If BroadcastChannel is not available, always returns "solo".
   */
  start(): TabRole {
    if (typeof BroadcastChannel === "undefined") {
      this.role = "solo";
      return "solo";
    }

    this.channel = new BroadcastChannel(`fibersse:${this.channelKey}`);
    this.channel.onmessage = (e: MessageEvent<TabMessage>) =>
      this.handleMessage(e.data);

    // Race: try to claim leadership immediately. If another tab already
    // sent a heartbeat recently, we'll see it and back off to follower.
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
    if (this.role === "leader") {
      this.broadcast({ type: "leader-resign", channelKey: this.channelKey });
    }
    this.channel?.close();
    this.channel = null;
  }

  private claimLeadership(): void {
    this.role = "leader";
    this.broadcast({ type: "claim-leadership", channelKey: this.channelKey });
    this.startHeartbeat();
    this.callbacks.onBecomeLeader();
  }

  private becomeFollower(): void {
    if (this.role === "leader") {
      this.clearTimers();
    }
    this.role = "follower";
    this.resetLeaderTimeout();
    this.callbacks.onBecomeFollower();
  }

  private handleMessage(msg: TabMessage): void {
    if (msg.channelKey !== this.channelKey) return;

    switch (msg.type) {
      case "claim-leadership":
        // Another tab claimed leadership — become follower
        if (this.role === "leader") {
          // Two tabs raced. The one that receives this backs off.
          this.clearTimers();
          this.role = "follower";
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
        // Leader is leaving — race to claim
        this.clearLeaderTimeout();
        // Small random delay (0–200ms) to avoid all tabs claiming simultaneously
        setTimeout(
          () => {
            if (!this.closed) this.claimLeadership();
          },
          Math.random() * 200
        );
        break;

      case "sse-event": {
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
    }, HEARTBEAT_INTERVAL_MS);
  }

  private resetLeaderTimeout(): void {
    this.clearLeaderTimeout();
    this.leaderTimeoutTimer = setTimeout(() => {
      // Leader went silent — claim leadership
      if (!this.closed && this.role === "follower") {
        this.claimLeadership();
      }
    }, LEADER_TIMEOUT_MS);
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
      // Channel may be closed during teardown
    }
  }
}
