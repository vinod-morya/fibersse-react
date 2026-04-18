import { useEffect, useRef, useCallback, useState } from "react";
import type { SSEConfig, ConnectedEvent } from "./types";
import { TabLeaderCoordinator } from "./tab-leader";

const DEFAULT_URL = "/api/v1/events/stream";
const DEFAULT_TICKET_URL = "/api/sse/ticket";
const DEFAULT_MAX_RECONNECT = 8;
const DEFAULT_BASE_BACKOFF = 3000;
const DEFAULT_MAX_BACKOFF = 60000;
const JITTER_FACTOR = 0.3;

export interface UseSSEReturn {
  /** Whether the SSE connection is active (leader) or relayed (follower). */
  connected: boolean;
  /** Connection ID assigned by the fibersse hub. */
  connectionId: string | null;
  /** "leader" | "follower" | "solo". Solo = BroadcastChannel unavailable. */
  tabRole: "leader" | "follower" | "solo";
  /** Manually disconnect. */
  disconnect: () => void;
  /** Manually reconnect (resets backoff). */
  reconnect: () => void;
}

/**
 * Core SSE hook — connects to a fibersse hub and dispatches events.
 *
 * Multi-tab optimisation: when multiple tabs with the same `channelKey` are
 * open, only one tab ("leader") holds the actual EventSource. The others
 * ("followers") receive events via BroadcastChannel at zero server cost.
 * Leader election is automatic — if the leader tab closes, a follower takes
 * over within ~200ms.
 *
 * Falls back to a direct connection ("solo") when BroadcastChannel is
 * unavailable (SSR, some private-browsing modes).
 *
 * @example
 * ```tsx
 * const { connected, tabRole } = useSSE({
 *   channelKey: "creator-panel",        // all tabs with same key share one connection
 *   topics: ["orders", "dashboard"],
 *   onEvent: {
 *     invalidate: (data) => queryClient.invalidateQueries([data.resource]),
 *     progress:   (data) => setProgress(data.pct),
 *   },
 * });
 * ```
 */
export function useSSE(
  config: SSEConfig & {
    /**
     * Namespace key for cross-tab coordination. All tabs using the same key
     * share a single server connection via BroadcastChannel leader election.
     * Default: derived from `url + topics` (safe but less stable across routes).
     */
    channelKey?: string;
    /** Event handlers keyed by SSE event type. */
    onEvent?: Record<string, (data: unknown) => void>;
    /** Called on successful connection (leader or relayed). */
    onConnect?: (event: ConnectedEvent) => void;
    /** Called when server is shutting down (graceful drain). */
    onServerShutdown?: () => void;
    /** Called when a connection error occurs. */
    onError?: (error: unknown) => void;
  }
): UseSSEReturn {
  const {
    url = DEFAULT_URL,
    ticketUrl = DEFAULT_TICKET_URL,
    topics,
    enabled = true,
    maxReconnectAttempts = DEFAULT_MAX_RECONNECT,
    baseBackoffMs = DEFAULT_BASE_BACKOFF,
    maxBackoffMs = DEFAULT_MAX_BACKOFF,
    visibilityAware = true,
    headers,
    credentials = "include",
    channelKey,
    onEvent,
    onConnect,
    onServerShutdown,
    onError,
  } = config;

  const resolvedKey = channelKey ?? `${url}:${topics.slice().sort().join(",")}`;

  const [connected, setConnected] = useState(false);
  const [connectionId, setConnectionId] = useState<string | null>(null);
  const [tabRole, setTabRole] = useState<"leader" | "follower" | "solo">("solo");

  const esRef = useRef<EventSource | null>(null);
  const reconnectRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const attemptRef = useRef(0);
  const mountedRef = useRef(true);
  const coordinatorRef = useRef<TabLeaderCoordinator | null>(null);

  // Stable refs for callbacks — avoids effect re-runs on every render
  const onEventRef = useRef(onEvent);
  onEventRef.current = onEvent;
  const onConnectRef = useRef(onConnect);
  onConnectRef.current = onConnect;
  const onShutdownRef = useRef(onServerShutdown);
  onShutdownRef.current = onServerShutdown;
  const onErrorRef = useRef(onError);
  onErrorRef.current = onError;

  const disconnect = useCallback(() => {
    if (reconnectRef.current) {
      clearTimeout(reconnectRef.current);
      reconnectRef.current = null;
    }
    if (esRef.current) {
      esRef.current.close();
      esRef.current = null;
    }
    setConnected(false);
    setConnectionId(null);
  }, []);

  const scheduleReconnect = useCallback(
    (attempt: number) => {
      if (!mountedRef.current || !enabled) return;
      if (attempt >= maxReconnectAttempts) return;
      if (visibilityAware && document.hidden) return;

      const base = Math.min(baseBackoffMs * Math.pow(2, attempt), maxBackoffMs);
      const jitter = Math.random() * base * JITTER_FACTOR;
      attemptRef.current = attempt + 1;
      reconnectRef.current = setTimeout(() => {
        if (mountedRef.current && enabled) connect();
      }, base + jitter);
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [enabled, maxReconnectAttempts, baseBackoffMs, maxBackoffMs, visibilityAware]
  );

  // connect() opens a real EventSource — only called by the leader tab.
  const connect = useCallback(async () => {
    if (!enabled || !mountedRef.current) return;

    if (esRef.current) {
      esRef.current.close();
      esRef.current = null;
    }

    try {
      const ticketRes = await fetch(ticketUrl, {
        method: "POST",
        credentials,
        headers: { "Content-Type": "application/json", ...headers },
      });

      if (!ticketRes.ok) throw new Error(`Ticket request failed: ${ticketRes.status}`);

      const ticketData = await ticketRes.json();
      const ticket = ticketData?.data?.ticket || ticketData?.ticket || ticketData;
      if (!ticket || typeof ticket !== "string") throw new Error("No ticket in response");

      const sseUrl = new URL(url, window.location.origin);
      sseUrl.searchParams.set("ticket", ticket);
      sseUrl.searchParams.set("topics", topics.join(","));

      const es = new EventSource(sseUrl.toString());
      esRef.current = es;

      es.addEventListener("connected", (e) => {
        if (!mountedRef.current) return;
        setConnected(true);
        attemptRef.current = 0;
        try {
          const data = JSON.parse((e as MessageEvent).data);
          setConnectionId(data.connection_id || null);
          onConnectRef.current?.(data);
          // Relay to follower tabs
          coordinatorRef.current?.relayConnected(data);
        } catch { /* ignore */ }
      });

      es.addEventListener("server-shutdown", () => {
        if (!mountedRef.current) return;
        onShutdownRef.current?.();
        coordinatorRef.current?.relayDisconnected();
        disconnect();
        attemptRef.current = 0;
        scheduleReconnect(0);
      });

      // Register event handlers + relay to followers
      const registered = new Set<string>();
      const registerHandlers = () => {
        const handlers = onEventRef.current;
        if (!handlers) return;
        for (const eventType of Object.keys(handlers)) {
          if (registered.has(eventType)) continue;
          registered.add(eventType);
          es.addEventListener(eventType, (e) => {
            if (!mountedRef.current) return;
            try {
              const data = JSON.parse((e as MessageEvent).data);
              onEventRef.current?.[eventType]?.(data);
              // Forward to follower tabs so they get the event without a connection
              coordinatorRef.current?.relayEvent(eventType, data);
            } catch { /* ignore parse errors */ }
          });
        }
      };
      registerHandlers();

      es.onerror = (event) => {
        if (!mountedRef.current) return;
        onErrorRef.current?.(event);
        setConnected(false);
        setConnectionId(null);
        coordinatorRef.current?.relayDisconnected();
        es.close();
        esRef.current = null;
        scheduleReconnect(attemptRef.current);
      };
    } catch (err) {
      onErrorRef.current?.(err);
      scheduleReconnect(attemptRef.current);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [enabled, url, ticketUrl, topics.join(","), credentials, disconnect, scheduleReconnect]);

  // Tab leader coordination setup
  useEffect(() => {
    const coordinator = new TabLeaderCoordinator(resolvedKey, {
      onBecomeLeader: () => {
        setTabRole("leader");
        // If we were a follower and just became leader, open a real connection
        if (enabled && mountedRef.current) {
          attemptRef.current = 0;
          connect();
        }
      },
      onBecomeFollower: () => {
        setTabRole("follower");
        // Close any direct connection — the leader handles it
        disconnect();
        setConnected(false);
      },
      onRelayedEvent: (type, data) => {
        if (!mountedRef.current) return;
        onEventRef.current?.[type]?.(data);
      },
      onRelayedConnected: (data) => {
        if (!mountedRef.current) return;
        setConnected(true);
        try {
          const d = data as { connection_id?: string };
          setConnectionId(d.connection_id ?? null);
          onConnectRef.current?.(data as ConnectedEvent);
        } catch { /* ignore */ }
      },
      onRelayedDisconnected: () => {
        if (!mountedRef.current) return;
        setConnected(false);
        setConnectionId(null);
      },
    });

    coordinatorRef.current = coordinator;
    const role = coordinator.start();
    setTabRole(role);

    // "solo" means BroadcastChannel unavailable — act as our own leader
    if (role === "leader" || role === "solo") {
      if (enabled) connect();
    }
    // "follower" waits for relayed events — no direct connection

    return () => {
      coordinator.close();
      coordinatorRef.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [resolvedKey]);

  // Visibility-aware pause/resume
  useEffect(() => {
    if (!visibilityAware) return;
    const handleVisibility = () => {
      const role = coordinatorRef.current?.getRole() ?? "solo";
      if (document.hidden) {
        // Only leaders manage the real connection
        if (role === "leader" || role === "solo") {
          if (esRef.current) {
            esRef.current.close();
            esRef.current = null;
          }
          if (reconnectRef.current) {
            clearTimeout(reconnectRef.current);
            reconnectRef.current = null;
          }
          setConnected(false);
        }
      } else if (!esRef.current && enabled && (role === "leader" || role === "solo")) {
        attemptRef.current = 0;
        connect();
      }
    };
    document.addEventListener("visibilitychange", handleVisibility);
    return () => document.removeEventListener("visibilitychange", handleVisibility);
  }, [visibilityAware, enabled, connect]);

  // Enabled/disabled toggle
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      disconnect();
    };
  }, [disconnect]);

  const reconnect = useCallback(() => {
    const role = coordinatorRef.current?.getRole() ?? "solo";
    if (role === "leader" || role === "solo") {
      attemptRef.current = 0;
      disconnect();
      connect();
    }
  }, [disconnect, connect]);

  return { connected, connectionId, tabRole, disconnect, reconnect };
}
