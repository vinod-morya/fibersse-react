import { useCallback } from "react";
import { useSSE } from "./use-sse";
import type { UseSSEConfig } from "./use-sse";
import type { InvalidationEvent, ProgressEvent, CompleteEvent, BatchEvent } from "./types";

export interface UseSSEInvalidationConfig extends Omit<UseSSEConfig, "onEvent"> {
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
export function useSSEInvalidation(config: UseSSEInvalidationConfig) {
  const { onInvalidate, onBatch, onProgress, onComplete, onSignal, ...sseConfig } = config;

  const handleInvalidate = useCallback(
    (data: unknown) => {
      if (!onInvalidate) return;
      const event = data as InvalidationEvent;
      onInvalidate(event.resource, event.action, event.resource_id, event.hint);
    },
    [onInvalidate],
  );

  const handleBatch = useCallback(
    (data: unknown) => {
      if (!onBatch && !onInvalidate) return;
      const events = data as BatchEvent;
      if (!Array.isArray(events)) return;
      if (onBatch) {
        onBatch(events);
      } else if (onInvalidate) {
        for (const event of events) {
          onInvalidate(event.resource, event.action, event.resource_id, event.hint);
        }
      }
    },
    [onBatch, onInvalidate],
  );

  const handleProgress = useCallback(
    (data: unknown) => {
      if (!onProgress) return;
      const event = data as ProgressEvent;
      const { resource_id, current, total, pct, ...hint } = event;
      onProgress(resource_id, current, total, pct, Object.keys(hint).length > 0 ? (hint as Record<string, unknown>) : undefined);
    },
    [onProgress],
  );

  const handleComplete = useCallback(
    (data: unknown) => {
      if (!onComplete) return;
      const event = data as CompleteEvent;
      const { resource_id, status, ...hint } = event;
      onComplete(resource_id, status, Object.keys(hint).length > 0 ? (hint as Record<string, unknown>) : undefined);
    },
    [onComplete],
  );

  const handleSignal = useCallback(
    (data: unknown) => {
      if (!onSignal) return;
      const event = data as { signal?: string };
      onSignal(event?.signal ?? "refresh");
    },
    [onSignal],
  );

  return useSSE({
    ...sseConfig,
    onEvent: {
      invalidate: handleInvalidate,
      batch: handleBatch,
      progress: handleProgress,
      complete: handleComplete,
      signal: handleSignal,
    },
  });
}
