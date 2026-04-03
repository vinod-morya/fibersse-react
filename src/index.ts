/**
 * @fibersse/react — React hooks for fibersse
 *
 * Replace polling with SSE cache invalidation in one line.
 *
 * @example
 * ```tsx
 * import { useSSEInvalidation } from '@fibersse/react';
 *
 * const { connected } = useSSEInvalidation({
 *   topics: ['orders', 'dashboard'],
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
export type { UseSSEReturn } from "./use-sse";

// High-level invalidation hook
export { useSSEInvalidation } from "./use-sse-invalidation";
export type { UseSSEInvalidationConfig } from "./use-sse-invalidation";

// Types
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
