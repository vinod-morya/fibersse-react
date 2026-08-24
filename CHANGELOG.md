# Changelog

## [1.3.0] - 2026-08-24

### Fixed (P0)
- `keepAliveWhenHidden` (default **true**): the SDK used to close the
  `EventSource` on `document.hidden` and refuse to reconnect while hidden —
  the root cause of "the notification never arrives" on a backgrounded tab.
  `tab-leader.ts` also dropped relayed events on a hidden follower tab; fixed
  independently.
- `lastEventId` is now tracked and appended to the reconnect URL as
  `last_event_id` (configurable via `lastEventIdParam`) — matching the query
  param [fibersse v1.0.4-pc](https://github.com/vinod-morya/fibersse/releases/tag/v1.0.4-pc)'s
  `Handler()` now accepts, since a freshly constructed `EventSource` cannot
  set the `Last-Event-ID` header.

### Note
This release also brings `main` up to parity with `v1.2.0-pc` (v1.1 cross-tab
leader election + v1.2.0-pc multi-tab/circuit-breaker/`ConnectionManager`),
which had shipped and been tagged but never merged back to `main`.

## [1.0.0] - 2026-04-06

### Highlights
Stable release matching [fibersse v1.0.0](https://github.com/vinod-morya/fibersse/releases/tag/v1.0.0).
Production-validated at [PersonaCart](https://personacart.com) — multi-tenant SaaS with 7 real-time event types.

### No Breaking Changes from v0.1.0
The API is identical. This release marks production stability.

### What's Included
- `useSSEInvalidation()` — high-level hook for cache invalidation (TanStack Query, SWR)
- `useSSE()` — low-level hook for custom event handling
- Ticket authentication flow (EventSource can't send headers)
- Exponential backoff with jitter (3s → 60s cap)
- Visibility-aware disconnect/reconnect
- Full TypeScript types for all event payloads
- Zero runtime dependencies (React 18+ peer dep only)

## [0.1.0] - 2026-04-03

### Added — Initial Release
- `useSSE()` — low-level SSE connection hook
- `useSSEInvalidation()` — high-level cache invalidation hook
- Ticket-based authentication flow
- Exponential backoff reconnection (3s base, 60s max, 8 attempts)
- Browser visibility-aware connection management
- TypeScript types for all fibersse event payloads
- Zero runtime dependencies

[1.0.0]: https://github.com/vinod-morya/fibersse-react/compare/v0.1.0...v1.0.0
[0.1.0]: https://github.com/vinod-morya/fibersse-react/releases/tag/v0.1.0
