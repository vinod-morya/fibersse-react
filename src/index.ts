/**
 * @fibersse/react — React hooks for fibersse (v2)
 *
 * Replace polling with SSE cache invalidation. Multi-tab aware:
 * N open tabs → 1 server connection via BroadcastChannel leader election.
 *
 * @example
 * ```tsx
 * import { useSSEInvalidation } from '@fibersse/react';
 *
 * const { connected, tabRole } = useSSEInvalidation({
 *   channelKey: "app",
 *   topics: ["orders", "dashboard"],
 *   onInvalidate: (resource, action, id) => {
 *     queryClient.invalidateQueries({ queryKey: [resource] });
 *   },
 * });
 * ```
 *
 * @packageDocumentation
 */

// Core hook
export { useSSE } from "./use-sse";
export type { UseSSEConfig, UseSSEReturn } from "./use-sse";

// High-level invalidation hook
export { useSSEInvalidation } from "./use-sse-invalidation";
export type { UseSSEInvalidationConfig } from "./use-sse-invalidation";

// Tab coordination (advanced use / debug)
export { TabLeaderCoordinator } from "./tab-leader";
export type { TabRole, TabMessage, TabLeaderCallbacks, TabLeaderConfig } from "./tab-leader";

// Circuit breaker (advanced use / custom retry)
export { CircuitBreaker } from "./circuit-breaker";
export type { CircuitBreakerConfig, CircuitState } from "./circuit-breaker";

// Connection manager primitives (framework integration / testing)
export {
  subscribeSSE,
  getSSEStatus,
  getTabRole,
  getMetrics,
  onSSEStatusChange,
} from "./connection-manager";
export type {
  ConnectionManagerConfig,
  ConnectionMetrics,
  ConnectionStatus,
} from "./connection-manager";

// Event payload types
export type {
  SSEConfig,
  TicketConfig,
  ConnectedEvent,
  InvalidationEvent,
  ProgressEvent,
  CompleteEvent,
  BatchEvent,
  SignalEvent,
  FiberSSEEvent,
} from "./types";
