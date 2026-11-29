# Incoming recovery — checkpoint 9.2

Completed and verified on 2026-11-28. Step 9 remains in progress. This checkpoint
adds incoming queue inspection, processing history and confirmed retry to
Configuration → Log Service → Peer synchronization → Replication progress.
It does not activate synchronization or resolve ownership by operator override.

## Checklist

- [x] Show unresolved incoming updates, oldest acceptance first, 50 per page.
- [x] Expand a row to read attempt history, newest first, 25 per page.
- [x] Inspect conflict, predecessor wait, application and retry-budget states separately.
- [x] Confirm an incoming retry after repairing its reported cause.
- [x] Retain original content, receipts, stream sequence and every earlier attempt.
- [x] Record each successful manual retry with the verified operator identity.
- [x] Reject queued, claimed, waiting and applied updates as manual retry candidates.
- [x] Require the running incoming-application role; preserve global processing pause.
- [x] Protect v2 reads/writes with super-admin authorization and writes with CSRF.
- [x] Document all three added endpoints in Swagger.
- [x] Verify conflicts, concurrent confirmations, pagination and ambiguous source commits.
- [x] Verify audit failure rolls back the entire retry and later groups cannot overtake an unresolved predecessor.
- [x] Verify real scoring cookie/CSRF routes, upstream diagnostics and super-admin access for every recovery operation.
- [x] Preserve actual HTTP pagination parameters and strip unexpected nested response fields.
- [x] Close checkpoint 9.2 following the user's request to finish and verify it.

## Remaining Step 9 work outside checkpoint 9.2

- [ ] Add detailed forwarding/cloud/snapshot attempt history.
- [ ] Add reviewed snapshot retry/refresh and support-expiry/retention controls.
- [ ] Provision ownership, routes/grants and confirmed distributed activation.

The user confirmed one designated planning node owns shared catalogs across events.
Arena nodes own scoring, calls and results for their assigned arenas. That is the
policy for the next ownership checkpoint; this recovery action does not install it.

## API

All private paths use the existing loopback management bearer boundary. The browser
uses its scoring session and CSRF header through the v2 backend. No service bearer,
captured row content, encrypted credential or raw SQL error is returned.

| Method | Browser path (under /v2) | Private service path |
| --- | --- | --- |
| GET | /log/service/peers/applications | /v1/peers/applications |
| GET | /log/service/peers/applications/:origin/:group/attempts | /v1/peers/applications/:origin/:group/attempts |
| POST | /log/service/peers/applications/:origin/:group/retry | /v1/peers/applications/:origin/:group/retry |

Queue reads return `{items, next}`. Pass both `next.origin_node_id` and
`next.group_id` as `after_origin_node_id` and `after_group_id` to continue.
The cursor uses the immutable acceptance timestamp plus both original identities.
Applied groups leave the unresolved queue; an already-applied cursor still works.
These are live pages, so return to **Oldest unresolved** to revisit earlier blockers.
No total-count scan or unbounded history response is performed.

History reads return `{items, next_before}`. Pass `before_claim=next_before` for
older attempts. It is an exclusive positive integer cursor, bounded to 2147483647.
Unknown, duplicate, partial, empty and malformed pagination parameters are rejected.
History remains readable for an exact applied group through the API even though
that group has left the queue. An empty history means no worker claim occurred yet.

```json
{ "confirmed": true }
```

That is the entire retry request body. Success returns `{scheduled:true}` and means
the original is eligible for normal processing; it does not promise application.
`409 RETRY_NOT_AVAILABLE` means the current record is no longer failed/unclaimed.
`409 APPLICATION_DISABLED` means the running executable has no incoming application
role. Inspect current state after an uncertain HTTP response before trying again.

## Operator scenarios

1. **Temporary storage failure:** repair the cause, expand the failed update to
   inspect attempts, then confirm retry. The failure budget starts again at zero
   using the record's configured maximum (default three). Claim numbers continue.
2. **Ownership/schema conflict:** repair the actual trusted policy/schema through
   its reviewed workflow. Retrying without that repair produces another conflict;
   no owner, epoch, field value or version can be edited through recovery.
3. **Missing predecessor:** allow normal stream recovery. Waiting is not a manual
   retry candidate and does not spend the failure budget. Later known groups cannot
   overtake the earlier unresolved group. Snapshot admission fences are unchanged.
4. **Lost completion response after scoring commit:** the existing immutable scoring
   receipt is checked before effects. Service completion is reconciled without
   repeating scoring writes, audit effects or cross-arena winner propagation.
5. **Two confirmations or a stale browser row:** one atomic conditional update wins;
   the other request receives a conflict. No duplicate worker claim is manufactured.
6. **Processing paused:** retry may queue work when the application role is available,
   but the existing global control still prevents the worker from claiming it.

`attempts` is the current processing budget; `claim_count` is the lifetime number
of worker claims. Dependency waits contribute history but do not consume the failure
budget. The retry audit is metadata only: action `peer_application_retry`, actor,
original node/group pair and timestamp. It shares the established configuration
audit ledger and commits atomically with the queue transition.

## Structure and maintenance rules

| File | Responsibility |
| --- | --- |
| internal/application/peerconfig/recovery.go | Safe DTOs, narrow RecoveryStore port, identity/role validation. |
| internal/infrastructure/postgres/peer_recovery.go | Bounded read projections and atomic audited retry. |
| internal/presentation/httpapi/peer_recovery.go | Strict private pagination and confirmation routes. |
| webadmin/server/src/shared/v2/peer-recovery.ts | Validated request/response schemas; protected fields are stripped. |
| webadmin/server/src/presentation/http/v2/peer-recovery-openapi.ts | Swagger contract derived from those response schemas. |
| webadmin/src/application/v2/peer-recovery.ts | Frontend application port and safe read types. |
| webadmin/src/presentation/v2/PeerIncomingApplications.tsx | Queue pagination, lazy expansion and retry confirmation. |
| webadmin/src/presentation/v2/PeerApplicationHistory.tsx | Independently paginated attempt history. |

```go
// RetryOne requeues an exact failed original; only the worker can apply it.
func RetryOne(ctx context.Context, service *peerconfig.Service,
    original peerconfig.ApplicationRef, actor string) error {
    return service.RetryApplication(ctx, original, actor)
}
```

```ts
// Confirm first, then use the shared write helper to invalidate Log Service reads.
const retry = useV2Write(api.logService.peers.retryApplication);
await retry.mutateAsync({ origin_node_id: row.origin_node_id, group_id: row.group_id });
```

Keep recovery separate from authority provisioning and payload application. Never
rewrite accepted groups, delete attempts, mark an update applied from the UI, skip
sequences or reduce an ownership epoch to make a retry succeed. The integration
test's policy repair is isolated fixture setup, not an operator workflow.

Active queue and one expanded history read poll every ten seconds. Opening another
row closes the previous history to bound per-operator polling. Collapsing a row
unmounts its history observer; changing pages clears expansion. Leaving the progress
tab destroys its children and stops polling. Ordinary writes invalidate only the
`log_service` prefix; inactive reads remain cached/stale under existing TanStack rules.
Table contents scroll horizontally within their container on smaller screens.

## Validation and deployment

Tests use disposable local PostgreSQL schemas and HTTP listeners. Browser checks
use temporary dummy adapters, never active service credentials or live scoring data.
No business model, peer wire protocol, service schema or npm dependency changed;
no migration or package release is required. Deploy compatible service/backend/UI
versions together through the normal deployment process to expose these controls.

Remaining Step 9 work is tracked in [the plan](ARENA_SYNC_PLAN.md). Snapshot refresh
must reconcile any installed scoring receipt and remote confirmation before replacing
an artifact; this action is deliberately not approximated by resetting cursors or
deleting an unfinished installation. High-volume draw initialization and authority
transfer remain prerequisites for distributed activation.

Verification (2026-11-28): full Go race/PostgreSQL/HTTP suite and Go vet passed;
the final focused recovery tests additionally verify disabled-role and global-pause
behavior. All 21 backend v2 tests, backend build/typecheck, frontend build/typecheck
and focused frontend lint passed. Browser checks verified queue/history pagination,
confirmed retry and invalidation, collapsed-history polling cessation, unavailable
service feedback, and contained tables at the 390 px phone breakpoint in dark mode.
Browser warnings/errors were empty. Temporary preview files/listeners were removed.
Existing asset/bundle warnings remain tracked separately in the backend TODO file.

## Final verification and corrections

The final audit found and fixed two gaps that the original direct UI adapters did
not expose. The shared Axios `requestData` helper overwrote explicit query parameters
when no datatable argument was supplied. It now preserves `config.params` in that
case and retains the existing datatable serialization when an argument is supplied.
Queue/history cursor tests use the real adapter, so repeating the first page now fails
the regression test. In addition, incoming row response validation now strips unknown
nested fields, while command/reference input schemas remain strict. The v2 retry
route also rejects undocumented query parameters before contacting the service.

| Invariant / boundary | Evidence | Result |
| --- | --- | --- |
| Audit failure leaves no partially requeued work | PostgreSQL failure trigger inside the retry transaction | Passed |
| A retried successor cannot overtake its unresolved predecessor | Actual application claim query | Passed |
| Live claims and dependency waits cannot be manually retried | Actual service transitions | Passed |
| Timestamp ties and an applied cursor do not duplicate/lose page identities | 53 groups, equal timestamps, completion between reads | Passed |
| Private bearer, strict request bodies, GET body rejection and no-store responses | Actual Go management handler and PostgreSQL store | Passed |
| Cookie login, CSRF/origin guards, non-admin rejection and verified actor forwarding | Actual scoring router/auth/database plus private HTTP fixture | Passed |
| Nested private data is stripped and upstream 409/503 remain actionable | Backend HTTP adapter and real v2 routes | Passed |
| Queue/history cursors reach different data and retry invalidates current reads | Actual browser components and Axios against temporary HTTP fixture | Passed |
| One expanded history, phone containment and clean final load | Browser checks at 390 px, light/dark | Passed |

Final runs: full Go `-race` suite including disposable PostgreSQL/HTTP fixtures;
`go vet`; all 21 backend v2 tests; all 56 frontend tests; backend build/typecheck;
frontend build/typecheck; focused frontend lint. The browser's final clean load had
no warnings/errors. The preview used dummy HTTP data, not an activated multi-node
deployment. Active databases, service processes, credentials and environment files
were not changed. Multi-node resource/capacity acceptance remains Step 12.

Additional regression sources: `internal/infrastructure/postgres/peer_recovery_guards_test.go`,
`webadmin/server/tests/support/peer-recovery-fixture.ts`, the cookie-session integration
test, and `webadmin/tests/v2-peer-recovery.test.ts`. The existing recovery tests retain
ownership-conflict, receipt replay, retry concurrency, role and global-pause coverage.
