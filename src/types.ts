/**
 * Event payloads sent by fibersse server.
 */

/** Sent when SSE connection is established. */
export interface ConnectedEvent {
  connection_id: string;
  topics: string[];
}

/** Sent by hub.Invalidate() / hub.DomainEvent() — tells client to refetch. */
export interface InvalidationEvent {
  resource: string;
  action: "created" | "updated" | "deleted" | "refresh" | string;
  resource_id?: string;
  hint?: Record<string, unknown>;
}

/** Sent by hub.Progress() — coalesced progress updates. */
export interface ProgressEvent {
  resource_id: string;
  current: number;
  total: number;
  pct: number;
  [key: string]: unknown; // hint fields
}

/** Sent by hub.Complete() — operation finished. */
export interface CompleteEvent {
  resource_id: string;
  status: "completed" | "failed";
  [key: string]: unknown; // hint fields
}

/** Sent by hub.BatchDomainEvents() — multiple invalidations in one frame. */
export type BatchEvent = InvalidationEvent[];

/** Sent by hub.Signal() — generic refresh signal. */
export interface SignalEvent {
  signal: "refresh";
}

/** Union of all fibersse event types. */
export type FiberSSEEvent =
  | { type: "connected"; data: ConnectedEvent }
  | { type: "invalidate"; data: InvalidationEvent }
  | { type: "progress"; data: ProgressEvent }
  | { type: "complete"; data: CompleteEvent }
  | { type: "batch"; data: BatchEvent }
  | { type: "signal"; data: SignalEvent }
  | { type: "server-shutdown"; data: Record<string, never> }
  | { type: string; data: unknown };

/** Configuration for SSE ticket endpoint. */
export interface TicketConfig {
  /** URL to POST for a one-time ticket (default: "/api/sse/ticket"). */
  ticketUrl?: string;

  /** Extra headers for the ticket request (e.g., Authorization). */
  headers?: Record<string, string>;

  /** Credentials mode for ticket fetch (default: "include"). */
  credentials?: RequestCredentials;
}

/** Configuration for SSE connection. */
export interface SSEConfig extends TicketConfig {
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
