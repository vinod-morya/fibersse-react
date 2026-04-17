import { useEffect, useRef, useCallback, useState } from "react";
import type { SSEConfig, ConnectedEvent } from "./types";

const DEFAULT_URL = "/api/v1/events/stream";
const DEFAULT_TICKET_URL = "/api/sse/ticket";
const DEFAULT_MAX_RECONNECT = 8;
const DEFAULT_BASE_BACKOFF = 3000;
const DEFAULT_MAX_BACKOFF = 60000;
const JITTER_FACTOR = 0.3;

export interface UseSSEReturn {
  /** Whether the SSE connection is active. */
  connected: boolean;
  /** Connection ID assigned by the fibersse hub. */
  connectionId: string | null;
  /** Manually disconnect. */
  disconnect: () => void;
  /** Manually reconnect (resets backoff). */
  reconnect: () => void;
}

/**
 * Core SSE hook — connects to a fibersse hub and dispatches events.
 *
 * Handles: ticket authentication, exponential backoff reconnection,
 * visibility-aware disconnect/reconnect, and event parsing.
 *
 * @example
 * ```tsx
 * const { connected } = useSSE({
 *   topics: ["orders", "dashboard"],
 *   onEvent: {
 *     invalidate: (data) => console.log("refetch:", data.resource),
 *     progress: (data) => setProgress(data.pct),
 *   },
 * });
 * ```
 */
export function useSSE(
  config: SSEConfig & {
    /** Event handlers keyed by SSE event type. */
    onEvent?: Record<string, (data: unknown) => void>;
    /** Called on successful connection. */
    onConnect?: (event: ConnectedEvent) => void;
    /** Called when server is shutting down (graceful drain). */
    onServerShutdown?: () => void;
    /** Called when a connection error occurs (ticket fetch failure, EventSource error). */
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
    onEvent,
    onConnect,
    onServerShutdown,
    onError,
  } = config;

  const [connected, setConnected] = useState(false);
  const [connectionId, setConnectionId] = useState<string | null>(null);

  const esRef = useRef<EventSource | null>(null);
  const reconnectRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const attemptRef = useRef(0);
  const mountedRef = useRef(true);

  // Stable refs for callbacks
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

  const connect = useCallback(async () => {
    if (!enabled || !mountedRef.current) return;

    // Close existing
    if (esRef.current) {
      esRef.current.close();
      esRef.current = null;
    }

    try {
      // Get one-time ticket
      const ticketRes = await fetch(ticketUrl, {
        method: "POST",
        credentials,
        headers: {
          "Content-Type": "application/json",
          ...headers,
        },
      });

      if (!ticketRes.ok) {
        throw new Error(`Ticket request failed: ${ticketRes.status}`);
      }

      const ticketData = await ticketRes.json();
      const ticket =
        ticketData?.data?.ticket || ticketData?.ticket || ticketData;

      if (!ticket || typeof ticket !== "string") {
        throw new Error("No ticket in response");
      }

      // Build SSE URL
      const sseUrl = new URL(url, window.location.origin);
      sseUrl.searchParams.set("ticket", ticket);
      sseUrl.searchParams.set("topics", topics.join(","));

      const es = new EventSource(sseUrl.toString());
      esRef.current = es;

      // Connected
      es.addEventListener("connected", (e) => {
        if (!mountedRef.current) return;
        setConnected(true);
        attemptRef.current = 0;
        try {
          const data = JSON.parse((e as MessageEvent).data);
          setConnectionId(data.connection_id || null);
          onConnectRef.current?.(data);
        } catch {
          /* ignore */
        }
      });

      // Server shutdown
      es.addEventListener("server-shutdown", () => {
        if (!mountedRef.current) return;
        onShutdownRef.current?.();
        disconnect();
        attemptRef.current = 0;
        scheduleReconnect(0);
      });

      // Register event handlers
      const registered = new Set<string>();
      const registerHandlers = () => {
        const handlers = onEventRef.current;
        if (!handlers) return;

        for (const eventType of Object.keys(handlers)) {
          if (registered.has(eventType)) continue;
          registered.add(eventType);

          es.addEventListener(eventType, (e) => {
            if (!mountedRef.current) return;
            const handler = onEventRef.current?.[eventType];
            if (!handler) return;
            try {
              handler(JSON.parse((e as MessageEvent).data));
            } catch {
              /* ignore parse errors */
            }
          });
        }
      };
      registerHandlers();

      // Error — reconnect
      es.onerror = (event) => {
        if (!mountedRef.current) return;
        onErrorRef.current?.(event);
        setConnected(false);
        setConnectionId(null);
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

  // Visibility-aware
  useEffect(() => {
    if (!visibilityAware) return;

    const handleVisibility = () => {
      if (document.hidden) {
        if (esRef.current) {
          esRef.current.close();
          esRef.current = null;
        }
        if (reconnectRef.current) {
          clearTimeout(reconnectRef.current);
          reconnectRef.current = null;
        }
        setConnected(false);
      } else if (!esRef.current && enabled) {
        attemptRef.current = 0;
        connect();
      }
    };

    document.addEventListener("visibilitychange", handleVisibility);
    return () => document.removeEventListener("visibilitychange", handleVisibility);
  }, [visibilityAware, enabled, connect]);

  // Lifecycle
  useEffect(() => {
    mountedRef.current = true;
    if (enabled) connect();
    return () => {
      mountedRef.current = false;
      disconnect();
    };
  }, [enabled, connect, disconnect]);

  const reconnect = useCallback(() => {
    attemptRef.current = 0;
    disconnect();
    connect();
  }, [disconnect, connect]);

  return { connected, connectionId, disconnect, reconnect };
}
