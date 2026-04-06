# Changelog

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
