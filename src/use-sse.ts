import { useEffect, useRef, useCallback, useSyncExternalStore } from "react";
import {
  subscribeSSE,
  getSSEStatus,
  getTabRole,
  getMetrics,
  onSSEStatusChange,
} from "./connection-manager";
import type { ConnectionManagerConfig, ConnectionMetrics, ConnectionStatus } from "./connection-manager";
import type { TabRole } from "./tab-leader";
import type { ConnectedEvent } from "./types";

export interface UseSSEReturn {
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

export interface UseSSEConfig {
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
export function useSSE(config: UseSSEConfig): UseSSEReturn {
  const {
    channelKey,
    topics,
    onEvent,
    onConnect,
    onAuthFailure,
    enabled = true,
    ticketEndpoint = "/api/sse/ticket",
    streamEndpoint = "/api/v1/events/stream",
    connectionConfig,
    debug,
  } = config;

  const topicKey = [...topics].sort().join(",");

  // Stable refs for callbacks — handler changes don't cause reconnection
  const onEventRef = useRef(onEvent);
  onEventRef.current = onEvent;
  const onConnectRef = useRef(onConnect);
  onConnectRef.current = onConnect;
  const onAuthFailureRef = useRef(onAuthFailure);
  onAuthFailureRef.current = onAuthFailure;

  const unsubRef = useRef<(() => void) | null>(null);

  // useSyncExternalStore for React-safe concurrent-mode status
  const status = useSyncExternalStore(
    onSSEStatusChange,
    () => getSSEStatus(topics, streamEndpoint),
    () => "disconnected" as ConnectionStatus,
  );

  const tabRole = useSyncExternalStore(
    onSSEStatusChange,
    () => getTabRole(topics, streamEndpoint),
    () => "solo" as TabRole,
  );

  useEffect(() => {
    if (!enabled) return;

    // Proxy handlers delegate to refs → handler updates don't reconnect
    const proxyHandlers: Record<string, (data: unknown) => void> = {};
    const currentHandlers = onEventRef.current ?? {};
    for (const key of Object.keys(currentHandlers)) {
      proxyHandlers[key] = (data) => onEventRef.current?.[key]?.(data);
    }

    const managerConfig: ConnectionManagerConfig = {
      channelKey,
      ticketEndpoint,
      streamEndpoint,
      debug,
      onAuthFailure: () => onAuthFailureRef.current?.(),
      onConnect: (evt) => onConnectRef.current?.(evt),
      ...connectionConfig,
    };

    unsubRef.current = subscribeSSE(topics, proxyHandlers, managerConfig);

    return () => {
      unsubRef.current?.();
      unsubRef.current = null;
    };
    // Reconnect only when enabled, topic set, or endpoints change.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [enabled, topicKey, ticketEndpoint, streamEndpoint, channelKey]);

  const metrics = getMetrics(topics, streamEndpoint);

  const disconnect = useCallback(() => {
    unsubRef.current?.();
    unsubRef.current = null;
  }, []);

  const reconnect = useCallback(() => {
    disconnect();
    if (!enabled) return;
    const currentHandlers = onEventRef.current ?? {};
    const proxyHandlers: Record<string, (data: unknown) => void> = {};
    for (const key of Object.keys(currentHandlers)) {
      proxyHandlers[key] = (data) => onEventRef.current?.[key]?.(data);
    }
    const managerConfig: ConnectionManagerConfig = {
      channelKey,
      ticketEndpoint,
      streamEndpoint,
      debug,
      onAuthFailure: () => onAuthFailureRef.current?.(),
      onConnect: (evt) => onConnectRef.current?.(evt),
      ...connectionConfig,
    };
    unsubRef.current = subscribeSSE(topics, proxyHandlers, managerConfig);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [enabled, topicKey, channelKey, ticketEndpoint, streamEndpoint, disconnect]);

  return {
    connected: status === "connected",
    status,
    tabRole,
    connectionId: metrics.connectionId,
    metrics,
    disconnect,
    reconnect,
  };
}
