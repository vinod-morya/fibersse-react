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
type TabRole = "leader" | "follower" | "solo";
interface TabMessage {
    type: "leader-heartbeat" | "leader-resign" | "claim-leadership" | "sse-event" | "sse-connected" | "sse-disconnected";
    channelKey: string;
    payload?: unknown;
}
interface TabLeaderCallbacks {
    onBecomeLeader: () => void;
    onBecomeFollower: () => void;
    onRelayedEvent: (type: string, data: unknown) => void;
    onRelayedConnected: (data: unknown) => void;
    onRelayedDisconnected: () => void;
}
interface TabLeaderConfig {
    /** How often the leader sends a heartbeat to followers (ms). Default: 2000. */
    heartbeatIntervalMs?: number;
    /** How long a follower waits without a heartbeat before claiming leadership (ms). Default: 5000. */
    leaderTimeoutMs?: number;
    /** Max random jitter delay when racing to claim after leader-resign (ms). Default: 200. */
    claimDelayMs?: number;
    /** Optional observability callback fired on every role transition. */
    onRoleChange?: (role: TabRole) => void;
}
declare class TabLeaderCoordinator {
    private channel;
    private role;
    private heartbeatTimer;
    private leaderTimeoutTimer;
    private readonly channelKey;
    private readonly callbacks;
    private readonly cfg;
    private closed;
    private claimPending;
    constructor(channelKey: string, callbacks: TabLeaderCallbacks, config?: TabLeaderConfig);
    /**
     * Start coordination. Returns the initial role.
     * If BroadcastChannel is unavailable, always returns "solo".
     */
    start(): TabRole;
    getRole(): TabRole;
    /** Leader calls this to relay a parsed SSE event to all follower tabs. */
    relayEvent(type: string, data: unknown): void;
    /** Leader calls this when its SSE connection is established. */
    relayConnected(data: unknown): void;
    /** Leader calls this when its SSE connection drops. */
    relayDisconnected(): void;
    close(): void;
    private claimLeadership;
    private becomeFollower;
    private handleMessage;
    private startHeartbeat;
    private resetLeaderTimeout;
    private clearLeaderTimeout;
    private clearTimers;
    private broadcast;
}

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
type CircuitState = "CLOSED" | "OPEN" | "HALF_OPEN";
interface CircuitBreakerConfig {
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
declare class CircuitBreaker {
    private state;
    private consecutiveAuthFailures;
    private connectionWindow;
    private openedAt;
    private readonly cfg;
    constructor(config?: CircuitBreakerConfig);
    /** Returns true if the caller is allowed to attempt a connection. */
    canAttempt(): boolean;
    /** Call when a connection (or ticket fetch) succeeds. */
    recordSuccess(): void;
    /**
     * Call when a ticket fetch returns a 4xx (auth failure).
     * These should not be retried exponentially — open immediately at threshold.
     */
    recordAuthFailure(): void;
    /**
     * Call when a connection attempt fails for non-auth reasons
     * (network error, 5xx, EventSource error).
     */
    recordConnectionFailure(): void;
    getState(): CircuitState;
    /** How many ms until the circuit moves to HALF_OPEN (or 0 if already open/ready). */
    msUntilProbe(): number;
    private open;
    private transition;
}

/**
 * Event payloads sent by fibersse server.
 */
/** Sent when SSE connection is established. */
interface ConnectedEvent {
    connection_id: string;
    topics: string[];
}
/** Sent by hub.Invalidate() / hub.DomainEvent() — tells client to refetch. */
interface InvalidationEvent {
    resource: string;
    action: "created" | "updated" | "deleted" | "refresh" | string;
    resource_id?: string;
    hint?: Record<string, unknown>;
}
/** Sent by hub.Progress() — coalesced progress updates. */
interface ProgressEvent {
    resource_id: string;
    current: number;
    total: number;
    pct: number;
    [key: string]: unknown;
}
/** Sent by hub.Complete() — operation finished. */
interface CompleteEvent {
    resource_id: string;
    status: "completed" | "failed";
    [key: string]: unknown;
}
/** Sent by hub.BatchDomainEvents() — multiple invalidations in one frame. */
type BatchEvent = InvalidationEvent[];
/** Sent by hub.Signal() — generic refresh signal. */
interface SignalEvent {
    signal: "refresh";
}
/** Union of all fibersse event types. */
type FiberSSEEvent = {
    type: "connected";
    data: ConnectedEvent;
} | {
    type: "invalidate";
    data: InvalidationEvent;
} | {
    type: "progress";
    data: ProgressEvent;
} | {
    type: "complete";
    data: CompleteEvent;
} | {
    type: "batch";
    data: BatchEvent;
} | {
    type: "signal";
    data: SignalEvent;
} | {
    type: "server-shutdown";
    data: Record<string, never>;
} | {
    type: string;
    data: unknown;
};
/** Configuration for SSE ticket endpoint. */
interface TicketConfig {
    /** URL to POST for a one-time ticket (default: "/api/sse/ticket"). */
    ticketUrl?: string;
    /** Extra headers for the ticket request (e.g., Authorization). */
    headers?: Record<string, string>;
    /** Credentials mode for ticket fetch (default: "include"). */
    credentials?: RequestCredentials;
}
/** Configuration for SSE connection. */
interface SSEConfig extends TicketConfig {
    /** SSE endpoint URL (default: "/api/v1/events/stream"). */
    url?: string;
    /** Topics to subscribe to. */
    topics: string[];
    /** Whether to connect (default: true). Set false when not authenticated. */
    enabled?: boolean;
    /** Max reconnect attempts before giving up (default: 8). */
    maxReconnectAttempts?: number;
    /** Base backoff in ms (default: 3000). Exponential with jitter. */
    baseBackoffMs?: number;
    /** Max backoff in ms (default: 60000). */
    maxBackoffMs?: number;
    /** Disconnect when browser tab is hidden (default: true). */
    visibilityAware?: boolean;
}

/**
 * SSE Connection Manager — singleton per (streamEndpoint, topics) key.
 *
 * Features:
 *   - One EventSource per unique topic-set (shared across all React components)
 *   - Cross-tab leader election via BroadcastChannel (TabLeaderCoordinator)
 *     → N open tabs = 1 real EventSource on the leader, followers relay via BC
 *   - Circuit breaker: stops hammering dead/auth-failed endpoints
 *   - AbortController on ticket fetch (configurable timeout, default 5s)
 *   - Exponential backoff with jitter on reconnect
 *   - Visibility-aware: by default STAYS OPEN while hidden (a hidden tab is
 *     exactly when a notification matters); opt into closing on hidden via
 *     `keepAliveWhenHidden: false`
 *   - 5s grace period on last-subscriber-unsubscribe (survives SPA nav)
 *   - WeakMap-based event type dedup prevents double-registration
 */

type EventHandler = (data: unknown) => void;
type ConnectionStatus = "connected" | "connecting" | "disconnected" | "error" | "blocked";
interface ConnectionMetrics {
    connectedAt: number | null;
    connectionId: string | null;
    reconnectAttempts: number;
    messagesReceived: number;
    tabRole: TabRole;
    circuitState: "CLOSED" | "OPEN" | "HALF_OPEN";
}
interface ConnectionManagerConfig {
    /** BroadcastChannel namespace. Required — all tabs with same key share one EventSource. */
    channelKey: string;
    /** Ticket endpoint (default: "/api/sse/ticket"). */
    ticketEndpoint?: string;
    /** Stream endpoint (default: "/api/v1/events/stream"). */
    streamEndpoint?: string;
    /** AbortController timeout on ticket fetch in ms (default: 5000). */
    ticketTimeoutMs?: number;
    /** Max reconnect attempts before giving up (default: 8). */
    maxReconnectAttempts?: number;
    /** Base backoff in ms (default: 3000). */
    baseBackoffMs?: number;
    /** Max backoff cap in ms (default: 60000). */
    maxBackoffMs?: number;
    /** Jitter factor 0–1 applied to backoff (default: 0.3). */
    jitterFactor?: number;
    /** Grace period to keep connection alive after last unsubscribe, ms (default: 5000). */
    gracePeriodMs?: number;
    /** Called on 401/403 from ticket endpoint — app should refresh auth. */
    onAuthFailure?: () => void;
    /** Called on every successful connect (connection_id + topics). */
    onConnect?: (event: ConnectedEvent) => void;
    /** TabLeaderCoordinator config overrides. */
    tabLeaderConfig?: TabLeaderConfig;
    /** CircuitBreaker config overrides. */
    circuitBreakerConfig?: CircuitBreakerConfig;
    /** Enable console debug logs. */
    debug?: boolean;
    /**
     * Keep the real EventSource open while the tab is hidden (default: true).
     *
     * A hidden tab is exactly when a notification matters most (background tab,
     * locked phone) — closing the connection there means the app goes deaf right
     * when it needs to ring. Set `false` only if this stream is high-volume and
     * losing hidden-tab updates is acceptable; the fibersse server already
     * throttles a backgrounded connection's send rate server-side, so keeping it
     * open does not mean keeping it at full rate.
     */
    keepAliveWhenHidden?: boolean;
    /**
     * Query param name used to carry the last received SSE event id on
     * reconnect (default: "last_event_id"). Native EventSource can't set the
     * `Last-Event-ID` header itself once a fresh instance is constructed, so the
     * id has to ride the URL instead. The fibersse server must read this query
     * param and replay from it — override the name to match your server if it
     * expects something else.
     */
    lastEventIdParam?: string;
}
/**
 * Subscribe to SSE events. Returns an unsubscribe function.
 *
 * First subscriber for a (streamEndpoint, topics) key opens the connection.
 * Last subscriber triggers a 5s grace period, then closes.
 */
declare function subscribeSSE(topics: string[], handlers: Record<string, EventHandler>, config: ConnectionManagerConfig): () => void;
/** Get connection status for a set of topics + stream endpoint. */
declare function getSSEStatus(topics: string[], streamEndpoint?: string): ConnectionStatus;
/** Subscribe to any status change (for useSyncExternalStore). */
declare function onSSEStatusChange(listener: () => void): () => void;
/** Get tab role for a connection. */
declare function getTabRole(topics: string[], streamEndpoint?: string): TabRole;
/** Get metrics snapshot for a connection. */
declare function getMetrics(topics: string[], streamEndpoint?: string): ConnectionMetrics;

interface UseSSEReturn {
    /** Whether the SSE connection is active (leader direct, or follower relayed). */
    connected: boolean;
    /** Full connection status: "connected" | "connecting" | "disconnected" | "error" | "blocked". */
    status: ConnectionStatus;
    /** "leader" | "follower" | "solo". */
    tabRole: TabRole;
    /** Connection ID assigned by the fibersse hub (null until connected). */
    connectionId: string | null;
    /** Live metrics snapshot for observability/debug. */
    metrics: ConnectionMetrics;
    /** Manually close the subscription (does NOT close shared connection if others exist). */
    disconnect: () => void;
    /** Force reconnect (only effective for leader/solo tabs). */
    reconnect: () => void;
}
interface UseSSEConfig {
    /**
     * BroadcastChannel namespace. Required.
     * All tabs using the same channelKey share one real EventSource.
     * Use a stable app-wide key: "creator-panel", "admin-console", etc.
     */
    channelKey: string;
    /** Topics to subscribe to. */
    topics: string[];
    /** Event handlers keyed by SSE event type. Stable across renders via ref. */
    onEvent?: Record<string, (data: unknown) => void>;
    /** Called on successful connection. */
    onConnect?: (event: ConnectedEvent) => void;
    /**
     * Called when ticket endpoint returns 401/403.
     * Use to trigger re-auth (e.g., redirect to login, refresh token).
     */
    onAuthFailure?: () => void;
    /** Whether to connect (default: true). Set false when not authenticated. */
    enabled?: boolean;
    /** Ticket endpoint (default: "/api/sse/ticket"). */
    ticketEndpoint?: string;
    /** Stream endpoint (default: "/api/v1/events/stream"). */
    streamEndpoint?: string;
    /** ConnectionManager config overrides (backoff, timeouts, circuit breaker, etc.). */
    connectionConfig?: Partial<ConnectionManagerConfig>;
    /** Enable console debug logs. */
    debug?: boolean;
}
/**
 * Core SSE hook backed by the singleton ConnectionManager.
 *
 * Multiple components calling useSSE with the same `channelKey` + `topics`
 * share a single EventSource. Multiple browser tabs with the same `channelKey`
 * share a single EventSource via BroadcastChannel leader election.
 *
 * @example
 * ```tsx
 * const { connected, tabRole } = useSSE({
 *   channelKey: "creator-panel",
 *   topics: ["orders", "notifications"],
 *   onEvent: {
 *     invalidate: (data) => queryClient.invalidateQueries([data.resource]),
 *   },
 * });
 * ```
 */
declare function useSSE(config: UseSSEConfig): UseSSEReturn;

interface UseSSEInvalidationConfig extends Omit<UseSSEConfig, "onEvent"> {
    /**
     * Called when any resource is invalidated. This is your cache-busting hook.
     *
     * With TanStack Query:
     * ```ts
     * onInvalidate: (resource, action, id) => {
     *   queryClient.invalidateQueries({ queryKey: [resource] });
     *   if (id) queryClient.invalidateQueries({ queryKey: [resource, id] });
     * }
     * ```
     *
     * With SWR:
     * ```ts
     * onInvalidate: (resource) => mutate(`/api/${resource}`)
     * ```
     */
    onInvalidate?: (resource: string, action: string, resourceId?: string, hint?: Record<string, unknown>) => void;
    /** Called for batch invalidation (multiple resources in one event). */
    onBatch?: (events: InvalidationEvent[]) => void;
    /** Called for progress updates (coalesced). */
    onProgress?: (resourceId: string, current: number, total: number, pct: number, hint?: Record<string, unknown>) => void;
    /** Called when a long-running operation completes. */
    onComplete?: (resourceId: string, status: "completed" | "failed", hint?: Record<string, unknown>) => void;
    /** Called for generic refresh signals. */
    onSignal?: (topic: string) => void;
}
/**
 * High-level hook for cache invalidation via SSE.
 *
 * This is the primary hook for replacing polling in React applications.
 * Connects to a fibersse hub and routes events to your cache layer
 * (TanStack Query, SWR, or custom).
 *
 * @example
 * ```tsx
 * const { connected } = useSSEInvalidation({
 *   channelKey: "creator-panel",
 *   topics: ["orders", "products", "dashboard"],
 *   onInvalidate: (resource, action, id) => {
 *     queryClient.invalidateQueries({ queryKey: [resource] });
 *   },
 *   onBatch: (events) => {
 *     const resources = new Set(events.map(e => e.resource));
 *     resources.forEach(r => queryClient.invalidateQueries({ queryKey: [r] }));
 *   },
 * });
 * ```
 */
declare function useSSEInvalidation(config: UseSSEInvalidationConfig): UseSSEReturn;

export { type BatchEvent, CircuitBreaker, type CircuitBreakerConfig, type CircuitState, type CompleteEvent, type ConnectedEvent, type ConnectionManagerConfig, type ConnectionMetrics, type ConnectionStatus, type FiberSSEEvent, type InvalidationEvent, type ProgressEvent, type SSEConfig, type SignalEvent, type TabLeaderCallbacks, type TabLeaderConfig, TabLeaderCoordinator, type TabMessage, type TabRole, type TicketConfig, type UseSSEConfig, type UseSSEInvalidationConfig, type UseSSEReturn, getMetrics, getSSEStatus, getTabRole, onSSEStatusChange, subscribeSSE, useSSE, useSSEInvalidation };
