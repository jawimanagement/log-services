# Scoring UI change notifications — Step 10

Implemented 2026-11-29. Open scoring screens refresh after incoming synchronization commits on this
installation, without polling and without sending row contents to the browser.

## Flow

```text
log-services apply / snapshot install (scoring TX)
  └─ pg_notify('log_service_peer_changes', {"events":[…],"kinds":[…]})   delivered only on COMMIT
backend (one dedicated LISTEN connection, reconnect 1 s → 30 s)
  └─ GET /v2/changes/stream  (authenticated SSE: ready, change, resync, expire; heartbeat 25 s)
frontend useScoringChanges (EventSource with credentials)
  └─ entity kinds → TanStack prefixes (+ related prefixes) → coalesced invalidation every 400 ms
```

- Payloads contain only entity kinds and event IDs. Anything unexpected becomes a `resync` (refresh every
  synchronized view). Oversized notices degrade to a full refresh rather than failing the application.
- PostgreSQL does not replay notifications missed while disconnected. The listener emits `resync` after any
  reconnect, and the browser resyncs after every reconnect and after the planned 10-minute stream expiry
  (which re-verifies the access cookie). Rejected streams (expired session) retry with backoff up to 60 s.
- Invalidation uses the existing `invalidateV2` rules: active queries refetch, idle queries only become stale.
- Bounded: 200 concurrent streams per backend; the listener uses one PostgreSQL connection outside the pool.
- Local writes keep their existing write-time invalidation; notices cover incoming peer changes.

## Files

| File | Responsibility |
| --- | --- |
| log-services internal/infrastructure/postgres/peer_notify.go | Transactional metadata-only `pg_notify`. |
| webadmin/server/src/application/v2/change-feed.ts | Port and payload validation. |
| webadmin/server/src/infrastructure/v2/change-listener.ts | LISTEN connection, reconnect and resync. |
| webadmin/server/src/presentation/http/v2/change-stream.ts | SSE route, limits, heartbeat, expiry, shutdown. |
| webadmin/src/infrastructure/api/v2/changes.ts | EventSource adapter with reconnect recovery. |
| webadmin/src/presentation/v2/useScoringChanges.ts | Kind → prefix mapping and coalesced invalidation. |

## Verification (2026-11-29)

- Go: notifications arrive once per committed application with exact kinds/events; a rolled-back application
  sends none.
- Backend: payload validation; SSE ready/change/resync frames, parameter and auth rejection, shutdown; real
  PostgreSQL listener forwards committed notices, ignores rolled-back ones and resyncs after its connection is
  terminated. The tests caught and fixed a premature unsubscribe (`req` "close" fires right after a GET body).
- Frontend: kind → prefix mapping; adapter resync on reconnect/expiry/server resync, retry after rejection,
  unsubscribe.
- Not yet verified in a browser against a live multi-node deployment.
