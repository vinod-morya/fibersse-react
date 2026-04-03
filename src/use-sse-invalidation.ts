import { useCallback } from "react";
import { useSSE } from "./use-sse";
import type { SSEConfig, InvalidationEvent, ProgressEvent, CompleteEvent, BatchEvent } from "./types";

export interface UseSSEInvalidationConfig extends SSEConfig {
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
 * This is the **primary hook for replacing polling** in React applications.
 * It connects to a fibersse hub and routes events to your cache layer
 * (TanStack Query, SWR, or custom).
 *
 * @example
 * ```tsx
 * import { useSSEInvalidation } from '@fibersse/react';
 * import { useQueryClient } from '@tanstack/react-query';
 *
 * function App() {
 *   const queryClient = useQueryClient();
 *
 *   const { connected } = useSSEInvalidation({
 *     topics: ['orders', 'products', 'dashboard'],
 *     onInvalidate: (resource, action, id) => {
 *       queryClient.invalidateQueries({ queryKey: [resource] });
 *       if (id) queryClient.invalidateQueries({ queryKey: [resource, id] });
 *     },
 *     onBatch: (events) => {
 *       const resources = new Set(events.map(e => e.resource));
 *       resources.forEach(r => queryClient.invalidateQueries({ queryKey: [r] }));
 *     },
 *     onProgress: (id, current, total, pct) => {
 *       console.log(`Import ${id}: ${pct}%`);
 *     },
 *     onComplete: (id, status) => {
 *       if (status === 'completed') {
 *         queryClient.invalidateQueries();
 *         toast.success('Operation complete!');
 *       }
 *     },
 *   });
 *
 *   return <div>SSE: {connected ? 'live' : 'connecting...'}</div>;
 * }
 * ```
 */
export function useSSEInvalidation(config: UseSSEInvalidationConfig) {
  const {
    onInvalidate,
    onBatch,
    onProgress,
    onComplete,
    onSignal,
    ...sseConfig
  } = config;

  const handleInvalidate = useCallback(
    (data: unknown) => {
      if (!onInvalidate) return;
      const event = data as InvalidationEvent;
      onInvalidate(event.resource, event.action, event.resource_id, event.hint);
    },
    [onInvalidate]
  );

  const handleBatch = useCallback(
    (data: unknown) => {
      if (!onBatch && !onInvalidate) return;
      const events = data as BatchEvent;

      if (onBatch) {
        onBatch(events);
      } else if (onInvalidate) {
        // Fallback: call onInvalidate for each event in the batch
        for (const event of events) {
          onInvalidate(event.resource, event.action, event.resource_id, event.hint);
        }
      }
    },
    [onBatch, onInvalidate]
  );

  const handleProgress = useCallback(
    (data: unknown) => {
      if (!onProgress) return;
      const event = data as ProgressEvent;
      const { resource_id, current, total, pct, ...hint } = event;
      onProgress(resource_id, current, total, pct, Object.keys(hint).length > 0 ? hint : undefined);
    },
    [onProgress]
  );

  const handleComplete = useCallback(
    (data: unknown) => {
      if (!onComplete) return;
      const event = data as CompleteEvent;
      const { resource_id, status, ...hint } = event;
      onComplete(resource_id, status, Object.keys(hint).length > 0 ? hint : undefined);
    },
    [onComplete]
  );

  const handleSignal = useCallback(
    (data: unknown) => {
      if (!onSignal) return;
      // Signal events don't have a topic field — the topic is the SSE topic
      // The caller knows which topics they subscribed to
      onSignal("refresh");
    },
    [onSignal]
  );

  return useSSE({
    ...sseConfig,
    onEvent: {
      invalidate: handleInvalidate,
      batch: handleBatch,
      progress: handleProgress,
      complete: handleComplete,
      signal: handleSignal,
      // Pass through any custom event handlers from the caller
      ...sseConfig.topics.reduce(
        (acc, topic) => {
          // Don't override the built-in handlers
          if (!["invalidate", "batch", "progress", "complete", "signal"].includes(topic)) {
            acc[topic] = (data: unknown) => {
              // Custom topic events fall through to onInvalidate as a generic handler
              if (onInvalidate && data && typeof data === "object" && "resource" in data) {
                const event = data as InvalidationEvent;
                onInvalidate(event.resource, event.action, event.resource_id, event.hint);
              }
            };
          }
          return acc;
        },
        {} as Record<string, (data: unknown) => void>
      ),
    },
  });
}
