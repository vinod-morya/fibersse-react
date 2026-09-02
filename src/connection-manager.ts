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

import { TabLeaderCoordinator } from "./tab-leader";
import type { TabLeaderConfig, TabRole } from "./tab-leader";
import { CircuitBreaker } from "./circuit-breaker";
import type { CircuitBreakerConfig } from "./circuit-breaker";
import type { ConnectedEvent } from "./types";

// ── Types ────────────────────────────────────────────────────────────────────

type EventHandler = (data: unknown) => void;

interface Subscriber {
  id: string;
  handlers: Record<string, EventHandler>;
}

export type ConnectionStatus = "connected" | "connecting" | "disconnected" | "error" | "blocked";

export interface ConnectionMetrics {
  connectedAt: number | null;
  connectionId: string | null;
  reconnectAttempts: number;
  messagesReceived: number;
  tabRole: TabRole;
  circuitState: "CLOSED" | "OPEN" | "HALF_OPEN";
}

export interface ConnectionManagerConfig {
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

// ── Managed connection ───────────────────────────────────────────────────────

interface ManagedConnection {
  key: string;
  eventSource: EventSource | null;
  opening: boolean;
  subscribers: Map<string, Subscriber>;
  status: ConnectionStatus;
  connectionId: string | null;
  connectedAt: number | null;
  reconnectAttempt: number;
  reconnectTimeout: ReturnType<typeof setTimeout> | null;
  ticketEndpoint: string;
  streamEndpoint: string;
  topics: string[];
  lastEventId: string | null;
  coordinator: TabLeaderCoordinator;
  breaker: CircuitBreaker;
  messagesReceived: number;
  cfg: Required<ConnectionManagerConfig>;
}

// ── Module-level singleton registry ─────────────────────────────────────────

const connections = new Map<string, ManagedConnection>();
const statusListeners = new Set<() => void>();
let subscriberIdCounter = 0;

function notifyStatus(): void {
  for (const l of statusListeners) {
    try { l(); } catch { /* ignore */ }
  }
}

// ── Public API ───────────────────────────────────────────────────────────────

/**
 * Subscribe to SSE events. Returns an unsubscribe function.
 *
 * First subscriber for a (streamEndpoint, topics) key opens the connection.
 * Last subscriber triggers a 5s grace period, then closes.
 */
export function subscribeSSE(
  topics: string[],
  handlers: Record<string, EventHandler>,
  config: ConnectionManagerConfig,
): () => void {
  const streamEndpoint = config.streamEndpoint ?? "/api/v1/events/stream";
  const ticketEndpoint = config.ticketEndpoint ?? "/api/sse/ticket";
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  const id = `sub_${++subscriberIdCounter}`;

  let conn = connections.get(key);
  if (!conn) {
    conn = createConnection(key, topics, ticketEndpoint, streamEndpoint, config);
    connections.set(key, conn);
  }

  conn.subscribers.set(id, { id, handlers });

  if (conn.eventSource && conn.status === "connected") {
    registerHandlersOnSource(conn.eventSource, conn, id);
  } else if (conn.subscribers.size === 1 && !conn.eventSource) {
    openConnection(conn);
  }

  return () => {
    const c = connections.get(key);
    if (!c) return;
    c.subscribers.delete(id);
    if (c.subscribers.size === 0) {
      const gracePeriodMs = c.cfg.gracePeriodMs;
      setTimeout(() => {
        const check = connections.get(key);
        if (check && check.subscribers.size === 0) {
          closeConnection(check);
          check.coordinator.close();
          connections.delete(key);
          notifyStatus();
        }
      }, gracePeriodMs);
    }
  };
}

/** Get connection status for a set of topics + stream endpoint. */
export function getSSEStatus(
  topics: string[],
  streamEndpoint = "/api/v1/events/stream",
): ConnectionStatus {
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  return connections.get(key)?.status ?? "disconnected";
}

/** Subscribe to any status change (for useSyncExternalStore). */
export function onSSEStatusChange(listener: () => void): () => void {
  statusListeners.add(listener);
  return () => statusListeners.delete(listener);
}

/** Get tab role for a connection. */
export function getTabRole(
  topics: string[],
  streamEndpoint = "/api/v1/events/stream",
): TabRole {
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  return connections.get(key)?.coordinator.getRole() ?? "solo";
}

/** Get metrics snapshot for a connection. */
export function getMetrics(
  topics: string[],
  streamEndpoint = "/api/v1/events/stream",
): ConnectionMetrics {
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  const conn = connections.get(key);
  if (!conn) {
    return {
      connectedAt: null,
      connectionId: null,
      reconnectAttempts: 0,
      messagesReceived: 0,
      tabRole: "solo",
      circuitState: "CLOSED",
    };
  }
  return {
    connectedAt: conn.connectedAt,
    connectionId: conn.connectionId,
    reconnectAttempts: conn.reconnectAttempt,
    messagesReceived: conn.messagesReceived,
    tabRole: conn.coordinator.getRole(),
    circuitState: conn.breaker.getState(),
  };
}

// ── Internal: connection factory ─────────────────────────────────────────────

function createConnection(
  key: string,
  topics: string[],
  ticketEndpoint: string,
  streamEndpoint: string,
  userCfg: ConnectionManagerConfig,
): ManagedConnection {
  const cfg: Required<ConnectionManagerConfig> = {
    channelKey: userCfg.channelKey,
    ticketEndpoint: ticketEndpoint,
    streamEndpoint: streamEndpoint,
    ticketTimeoutMs: userCfg.ticketTimeoutMs ?? 5_000,
    maxReconnectAttempts: userCfg.maxReconnectAttempts ?? 8,
    baseBackoffMs: userCfg.baseBackoffMs ?? 3_000,
    maxBackoffMs: userCfg.maxBackoffMs ?? 60_000,
    jitterFactor: userCfg.jitterFactor ?? 0.3,
    gracePeriodMs: userCfg.gracePeriodMs ?? 5_000,
    onAuthFailure: userCfg.onAuthFailure ?? (() => undefined),
    onConnect: userCfg.onConnect ?? (() => undefined),
    tabLeaderConfig: userCfg.tabLeaderConfig ?? {},
    circuitBreakerConfig: userCfg.circuitBreakerConfig ?? {},
    debug: userCfg.debug ?? false,
    keepAliveWhenHidden: userCfg.keepAliveWhenHidden ?? true,
    lastEventIdParam: userCfg.lastEventIdParam ?? "last_event_id",
  };

  const breaker = new CircuitBreaker({
    ...cfg.circuitBreakerConfig,
    onStateChange: (state, reason) => {
      if (cfg.debug) console.debug(`[fibersse] circuit ${state}: ${reason}`);
    },
  });

  const conn: ManagedConnection = {
    key,
    eventSource: null,
    opening: false,
    subscribers: new Map(),
    status: "disconnected",
    connectionId: null,
    connectedAt: null,
    reconnectAttempt: 0,
    reconnectTimeout: null,
    ticketEndpoint,
    streamEndpoint,
    topics,
    lastEventId: null,
    coordinator: null as unknown as TabLeaderCoordinator, // assigned below
    breaker,
    messagesReceived: 0,
    cfg,
  };

  const coordinator = new TabLeaderCoordinator(
    cfg.channelKey,
    {
      onBecomeLeader: () => {
        if (cfg.debug) console.debug("[fibersse] became leader");
        conn.reconnectAttempt = 0;
        openConnection(conn);
      },
      onBecomeFollower: () => {
        if (cfg.debug) console.debug("[fibersse] became follower");
        closeConnection(conn);
        conn.status = "connecting"; // show as connecting (leader will relay connected)
        notifyStatus();
      },
      onRelayedEvent: (type, data) => {
        for (const sub of conn.subscribers.values()) {
          try { sub.handlers[type]?.(data); } catch { /* ignore */ }
        }
        conn.messagesReceived++;
      },
      onRelayedConnected: (data) => {
        conn.status = "connected";
        try {
          const d = data as ConnectedEvent;
          conn.connectionId = d.connection_id ?? null;
          conn.connectedAt = Date.now();
          cfg.onConnect(d);
        } catch { /* ignore */ }
        notifyStatus();
      },
      onRelayedDisconnected: () => {
        conn.status = "disconnected";
        conn.connectionId = null;
        conn.connectedAt = null;
        notifyStatus();
      },
    },
    cfg.tabLeaderConfig,
  );

  conn.coordinator = coordinator;
  const role = coordinator.start();
  if (cfg.debug) console.debug(`[fibersse] initial role: ${role}`);

  return conn;
}

// ── Internal: open/close ─────────────────────────────────────────────────────

async function openConnection(conn: ManagedConnection): Promise<void> {
  const { cfg } = conn;

  // Only leader/solo tabs open real connections.
  const role = conn.coordinator.getRole();
  if (role === "follower") return;

  // Reentrancy guard — createConnection() synchronously starts the
  // TabLeaderCoordinator, which for a solo tab fires onBecomeLeader ->
  // openConnection(conn) BEFORE subscribeSSE's own caller-side check
  // (`!conn.eventSource`) can see it, because this function is async and
  // conn.eventSource stays null until the ticket fetch resolves (~hundreds
  // of ms later). Without this, two EventSources get built for one
  // subscribeSSE() call; the first is orphaned (never closed, still open on
  // the server) and its later onerror poisons the real connection's status.
  if (conn.opening) return;
  conn.opening = true;

  // Circuit breaker check
  if (!conn.breaker.canAttempt()) {
    conn.status = "blocked";
    notifyStatus();
    if (cfg.debug) {
      console.debug(`[fibersse] circuit OPEN, blocked for ${conn.breaker.msUntilProbe()}ms`);
    }
    // Schedule retry when circuit moves to HALF_OPEN
    const wait = conn.breaker.msUntilProbe() + 100;
    conn.reconnectTimeout = setTimeout(() => openConnection(conn), wait);
    conn.opening = false;
    return;
  }

  conn.status = "connecting";
  notifyStatus();

  try {
    // Ticket fetch with AbortController timeout
    const abort = new AbortController();
    const timeoutId = setTimeout(() => abort.abort(), cfg.ticketTimeoutMs);

    let ticketRes: Response;
    try {
      ticketRes = await fetch(cfg.ticketEndpoint, {
        method: "POST",
        credentials: "include",
        signal: abort.signal,
      });
    } finally {
      clearTimeout(timeoutId);
    }

    // Auth failure — circuit breaker + notify app
    if (ticketRes.status === 401 || ticketRes.status === 403) {
      conn.breaker.recordAuthFailure();
      cfg.onAuthFailure();
      conn.status = "error";
      notifyStatus();
      scheduleReconnect(conn);
      return;
    }

    if (!ticketRes.ok) {
      conn.breaker.recordConnectionFailure();
      conn.status = "error";
      notifyStatus();
      scheduleReconnect(conn);
      return;
    }

    const ticketData = await ticketRes.json() as Record<string, unknown>;
    // Support both {data: {ticket}} and {ticket} response shapes
    const ticket =
      (ticketData?.data as Record<string, unknown>)?.ticket ??
      ticketData?.ticket;

    if (!ticket || typeof ticket !== "string") {
      conn.breaker.recordConnectionFailure();
      conn.status = "error";
      notifyStatus();
      scheduleReconnect(conn);
      return;
    }

    // Build EventSource URL
    const base = typeof window !== "undefined" ? window.location.origin : "";
    const sseUrl = new URL(cfg.streamEndpoint, base);
    sseUrl.searchParams.set("ticket", ticket);
    sseUrl.searchParams.set("topics", conn.topics.join(","));
    // Carry the last event id we actually saw into the new EventSource's URL —
    // a fresh EventSource never sends the browser's own Last-Event-ID header,
    // so resume must ride the query string instead. Requires server support.
    if (conn.lastEventId) {
      sseUrl.searchParams.set(cfg.lastEventIdParam, conn.lastEventId);
    }

    const es = new EventSource(sseUrl.toString(), { withCredentials: true });
    conn.eventSource = es;

    es.addEventListener("connected", (e) => {
      conn.status = "connected";
      conn.reconnectAttempt = 0;
      conn.breaker.recordSuccess();
      const msgId = (e as MessageEvent).lastEventId;
      if (msgId) conn.lastEventId = msgId;
      try {
        const data = JSON.parse((e as MessageEvent).data) as ConnectedEvent;
        conn.connectionId = data.connection_id ?? null;
        conn.connectedAt = Date.now();
        cfg.onConnect(data);
        conn.coordinator.relayConnected(data);
      } catch { /* ignore */ }
      notifyStatus();
    });

    es.addEventListener("server-shutdown", () => {
      conn.coordinator.relayDisconnected();
      closeConnection(conn);
      if (conn.subscribers.size > 0) scheduleReconnect(conn);
    });

    registerAllHandlers(es, conn);

    es.onerror = () => {
      // A superseded/orphaned EventSource (e.g. from a since-fixed double
      // open, or a stale closure after reconnect) must never be allowed to
      // mutate a connection that has since moved on to a different source.
      if (conn.eventSource !== es) return;
      conn.status = "error";
      conn.connectionId = null;
      conn.connectedAt = null;
      es.close();
      conn.eventSource = null;
      conn.coordinator.relayDisconnected();
      conn.breaker.recordConnectionFailure();
      notifyStatus();
      if (conn.subscribers.size > 0) scheduleReconnect(conn);
    };
  } catch (err) {
    // Network error or AbortError (ticket timeout)
    conn.breaker.recordConnectionFailure();
    conn.status = "error";
    notifyStatus();
    if (conn.subscribers.size > 0) scheduleReconnect(conn);
    if (cfg.debug) console.debug("[fibersse] openConnection error:", err);
  } finally {
    conn.opening = false;
  }
}

function closeConnection(conn: ManagedConnection): void {
  if (conn.reconnectTimeout) {
    clearTimeout(conn.reconnectTimeout);
    conn.reconnectTimeout = null;
  }
  if (conn.eventSource) {
    conn.eventSource.close();
    conn.eventSource = null;
  }
  conn.status = "disconnected";
  conn.connectionId = null;
  conn.connectedAt = null;
}

function scheduleReconnect(conn: ManagedConnection): void {
  const { cfg } = conn;
  if (conn.reconnectAttempt >= cfg.maxReconnectAttempts) return;
  if (!cfg.keepAliveWhenHidden && typeof document !== "undefined" && document.hidden) return;
  if (conn.coordinator.getRole() === "follower") return;

  const base = Math.min(
    cfg.baseBackoffMs * Math.pow(2, conn.reconnectAttempt),
    cfg.maxBackoffMs,
  );
  const jitter = Math.random() * base * cfg.jitterFactor;
  conn.reconnectAttempt++;

  conn.reconnectTimeout = setTimeout(() => {
    if (conn.subscribers.size > 0) openConnection(conn);
  }, base + jitter);
}

// ── Internal: handler registration ───────────────────────────────────────────

const registeredTypesMap = new WeakMap<EventSource, Set<string>>();

function registerAllHandlers(es: EventSource, conn: ManagedConnection): void {
  if (!registeredTypesMap.has(es)) registeredTypesMap.set(es, new Set());
  const registered = registeredTypesMap.get(es)!;

  for (const sub of conn.subscribers.values()) {
    for (const eventType of Object.keys(sub.handlers)) {
      if (registered.has(eventType)) continue;
      registered.add(eventType);
      attachEventListener(es, conn, eventType);
    }
  }
}

function registerHandlersOnSource(
  es: EventSource,
  conn: ManagedConnection,
  subscriberId: string,
): void {
  if (!registeredTypesMap.has(es)) registeredTypesMap.set(es, new Set());
  const registered = registeredTypesMap.get(es)!;
  const sub = conn.subscribers.get(subscriberId);
  if (!sub) return;

  for (const eventType of Object.keys(sub.handlers)) {
    if (registered.has(eventType)) continue;
    registered.add(eventType);
    attachEventListener(es, conn, eventType);
  }
}

function attachEventListener(es: EventSource, conn: ManagedConnection, eventType: string): void {
  es.addEventListener(eventType, (e) => {
    let data: unknown;
    try { data = JSON.parse((e as MessageEvent).data); } catch { return; }
    const msgId = (e as MessageEvent).lastEventId;
    if (msgId) conn.lastEventId = msgId;
    conn.messagesReceived++;
    // Relay to all subscribers that handle this event type
    for (const sub of conn.subscribers.values()) {
      try { sub.handlers[eventType]?.(data); } catch { /* ignore subscriber errors */ }
    }
    // Relay to follower tabs via BroadcastChannel
    conn.coordinator.relayEvent(eventType, data);
  });
}

// ── Visibility-aware management ───────────────────────────────────────────────

if (typeof document !== "undefined") {
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      // Tab hidden — close the real connection only for connections that
      // opted out of keepAliveWhenHidden (default: stay connected, since a
      // hidden/backgrounded tab is exactly when a notification matters most;
      // the fibersse server throttles a backgrounded connection's send rate
      // on its own, so staying open doesn't mean staying at full rate).
      // Followers have no EventSource to close either way.
      for (const conn of connections.values()) {
        const role = conn.coordinator.getRole();
        if ((role === "leader" || role === "solo") && !conn.cfg.keepAliveWhenHidden) {
          closeConnection(conn);
          notifyStatus();
        }
      }
    } else {
      // Tab visible — restore connections for leaders/solos with subscribers.
      for (const conn of connections.values()) {
        const role = conn.coordinator.getRole();
        if ((role === "leader" || role === "solo") && conn.subscribers.size > 0 && !conn.eventSource) {
          conn.reconnectAttempt = 0;
          openConnection(conn);
        }
      }
    }
  });
}
