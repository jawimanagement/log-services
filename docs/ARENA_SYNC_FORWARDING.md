# LAN forwarding and recovery — Step 6 review

Status: implemented for complete event-wide streams, behind an independent opt-in
sender flag. All verification uses disposable local schemas/listeners. Active
databases, environments and running services have not been changed.

The supported chain is arena A1 -> centralized C1 -> arena A2. Original group,
transaction, origin, sequence and digest survive every hop. C1 applies a received
group locally before releasing its frozen forwarding obligations. Planning can
travel in the reverse direction under its own independent ownership/version.
Disconnected centralized nodes still need the cloud feed/catch-up work in Step 7.

## Structure and ownership

| File | Responsibility |
| --- | --- |
| internal/application/peersync/forward.go | One bounded delivery/status use case and narrow ledger/transport ports. |
| internal/infrastructure/postgres/peer_forward_ledger.go | Claims, leases, attempts, connection backoff and durable remote observations. |
| internal/infrastructure/postgres/peer_sender.go | Live authorization, frozen destination and peer-secret resolution. |
| internal/infrastructure/peerclient/client.go | Bounded verified HTTP/TLS exchange and strict acknowledgments. |
| internal/infrastructure/postgres/peer_forward_runtime.go | Independent single-request sender loop and shutdown. |
| internal/infrastructure/postgres/peer_receipt.go | Authorized read-only receipt metadata. |
| internal/infrastructure/postgres/peer_forward_progress.go | Sanitized bounded management projection. |
| internal/infrastructure/postgres/migrations/0006_peer_forwarding.sql | Additive sender state and historical route snapshots. |
| internal/infrastructure/postgres/peer_lan_test.go | Real three-node scoring/service/HTTP simulation. |

Application/domain code does not import pgx, River or net/http. The ledger owns
retry state; River does not create a second peer retry budget. Existing direct
database-copy delivery continues to use its existing River workers.

```go
// ForwardOnce picks only the delivery and ledger behavior this use case needs.
func ForwardOnce(ctx context.Context, ledger peersync.ForwardLedger, delivery peersync.ForwardDelivery, workerID string) error {
    worker := peersync.Forwarder{Ledger: ledger, Delivery: delivery, WorkerID: workerID}
    return worker.Once(ctx)
}
```

Prefer focused adapters over adding peer networking to the generic database
repository or the scoring application transaction. Network I/O never holds a
scoring transaction open. One short service transaction claims work, a separate
bounded authorization transaction fences route revocation during transmission,
then another short transaction records the result.

## Routing and ordering rules

Capture/acceptance freezes the recipient set, endpoint and credential revision.
Duplicate acceptance does not resample routes. The original node, immediate
sender and local installation are excluded, and the unique group/recipient key
prevents repeated obligations when a group returns through another path.

Before every POST or receipt GET, the sender checks global processing preference,
the exact route and peer, credential revocation and complete event authorization.
Route/peer/credential row locks serialize completed revocations with admission to
the bounded request. An already admitted request may finish before a subsequent
revocation takes effect. Global pause prevents further admission; it does not
erase accepted work or cancel a proven remote receipt.

Changing a peer's endpoint or a route's credential does not silently retarget an
existing obligation. A mismatch stops with ROUTE_REVISION_CHANGED. Editing scopes
cannot widen the frozen recipient set. Future configuration UI must create
immutable revisions and offer an explicit reviewed recovery/retarget operation.

For each recipient + original node + event, the earliest known unresolved group
blocks later groups. Other recipients/origins can progress. An unknown missing
group may arrive through another route; scoring application still enforces the
contiguous original sequence and waits for its predecessor. Network acceptance
does not bypass that check or authorize an implicit baseline.

Newly adding a route does not backfill older groups. Provision a consistent
baseline/cursor before using it against an existing stream; Step 8 owns that
workflow. A disabled route waits. An explicitly revoked route is recorded as
revoked, never falsely marked delivered. Unresolved revoked obligations continue
to block their stream/source completion until an operator reviews recovery.

## Acceptance and application are different

| Observation | Meaning |
| --- | --- |
| POST /v1/sync/groups -> 202 with matching identity/digest | Recipient has durably stored the original group and obligations. |
| Local forwarding state delivered | This sender has persisted that durable acceptance. |
| Remote state received/applying/waiting_predecessor | Accepted, but scoring application is not complete. |
| Remote state applied | Recipient reports its scoring transaction committed. |
| Remote state conflict/needs_attention | Accepted group needs remote operator review. |

After acceptance, GET /v1/sync/groups/{origin_node_id}/{group_id} returns only the
acknowledgment schema under current authentication and origin/event/arena grants.
It has no request body, does not apply/enqueue anything, and remains available
while remote processing is paused. It never returns business fields or credentials.
See the [peer OpenAPI contract](PEER_API.openapi.json).

Pending remote states are checked no more frequently than every 30 seconds per
obligation. Actual delivery takes priority over status polling. Applied, conflict
and needs_attention stop automatic polling; later repairs need an explicit refresh
or supervised recheck in the Step 9 workflow. A status outage or authorization
error never downgrades an already accepted delivery. A missing remote receipt
after acceptance is REMOTE_RECEIPT_MISSING attention, not permission to invent a
new identity or silently resend a replacement history.

logs.processed remains the local source's captured-obligation completion flag.
For peer obligations it can become true after durable remote acceptance, while
remote scoring application is still pending. Direct database-copy obligations
must independently finish too. Neither flag promises every node globally applied
the change. Remote state is a timestamped last observation; stale observations
must not be presented as current remote liveness.

## Attempts, backoff and interrupted requests

The route retains its database-configured max_attempts, default three. Attempt
history distinguishes claims from processing budget: claim_count/attempt_number
identify admitted requests; attempt_count tracks spent processing attempts.
Status checks do not spend delivery attempts.

| Outcome | Handling |
| --- | --- |
| Connection/DNS/TLS failure or deadline | Wait with durable connection backoff; no processing attempt spent. |
| Remote 408/425/429 or 5xx | Wait; honor bounded Retry-After; no processing attempt spent. |
| Local pause or temporary route disable | Stop new admission; preserve obligations. |
| Invalid/mismatched/oversized receipt or unexpected success status | Spend a processing attempt; stop at route limit. |
| Unauthorized, identity collision, permanent request rejection or bad local configuration | Needs attention immediately; no blind repeated sending. |
| Crash/timeout after remote acceptance but before local completion | Lease recovery retries the same original identity; receiver deduplicates. |
| Status-check failure | Preserve delivered and last remote state; wait or stop polling visibly. |

Backoff begins at five seconds and caps at 300 seconds. Retry-After can increase
the delay up to that cap. Connection waits intentionally do not stop after three;
an offline local deployment must be able to reconnect without resetting every
record. Persistent TLS/configuration failures remain visible by safe category;
the operator may disable the route while fixing its settings.

A claim lasts 45 seconds and owns a unique attempt ID. Expired claims retain
interrupted history and return to the queue without spending processing attempts.
An old failure/completion cannot overwrite a newer claim. A valid receipt from
the current claim may finish after its lease time if it has not been replaced.
Durable receipt reconciliation uses exact replay; no in-memory queue is required.

## Resource and transport boundaries

The independent sender admits one unit per second, with one active request.
It shares the existing bounded service pool and never makes source ingestion
wait for an offline recipient. Each request has an eight-second total timeout;
the enclosing worker unit has a 12-second deadline. Shutdown cancels admitted
requests, waits for the loop, then closes idle connections and storage.

The transport disables ambient HTTP proxies, redirects and compression. It
verifies HTTPS certificates/hostnames normally; there is no insecure TLS switch.
Configured endpoints must be root HTTP(S) URLs without URL credentials, query,
fragment or an arbitrary API path. Bodies remain whole original groups within
the existing protocol bound. Response bodies are limited to 4 KiB and headers to
8 KiB. Receipt decoding rejects duplicate, unknown, case-mismatched and trailing
fields, then verifies original identity/digest. Remote diagnostics are discarded
instead of copied into operator messages.

Outbound peer credentials use a separate authenticated encryption purpose and
are bound to their local immutable credential revision. Database-password
envelopes cannot be substituted. The encrypted value is the recipient-issued
credential ID and random token, formatted as `<id>.<base64url-token>`; its identity
is the authenticated sending installation, which may relay explicitly delegated
original nodes. Tokens never appear in management responses or forwarding claims.
Only the protected authorization adapter constructs the short-lived transport input.

Request concurrency and allocations are bounded, but this is not yet the Step 12
resource benchmark for a shared 3 GB machine. Attempt history/outbox retention and
large-backlog operational limits remain part of Steps 8/12.

## Configuration and upgrade

```dotenv
LOG_SERVICE_PEER_FORWARD_ENABLED=false
LOG_SERVICE_PEER_ALLOW_HTTP=false
```

Forwarding, receiving and incoming application are independent startup flags.
The sender requires a stable encryption key, the existing source-runtime settings,
a provisioned local node, explicit routes/credentials and global processing
enabled. It can drain already captured work while new local capture is unavailable;
overall management health still reports an unavailable enabled runtime.

For this application's trusted local HTTP deployment, explicitly set
LOG_SERVICE_PEER_ALLOW_HTTP=true on sending nodes. HTTP exposes the peer bearer
token to that network. Leave it false for TLS deployments. The Ansible environment
example includes both independent flags; injected process settings continue to
take precedence over an optional environment file.

Service migration 0006 adds columns/indexes to existing peer tables; the managed
table count remains 25. It freezes existing queued destinations at upgrade time,
preserves attempt history and recovers any legacy pilot sending state. Existing
migration files are unchanged. Repeat structural repair preserves snapshots rather
than copying a changed endpoint into queued work. No scoring/Prisma/public entity
changed, so no scoring-entities publication or FE/BE package bump is required.

## Operator-visible progress

Private GET /v1/status now contains peer_forwarding_counts and a bounded
peer_forwarding list of up to 100 obligations, prioritizing unresolved work. Each
entry has original identity/event/sequence, local delivery state, processing
attempts, connection waits, acceptance timestamp, last remote state/check time,
next check/attempt time and a safe error code. Endpoints, secrets, SQL diagnostics
and payloads are omitted. The v2 status proxy/Swagger and FE read contract preserve
these optional fields while retaining compatibility with an older service.

```sql
-- Inspect safe local queue/application progress without selecting credentials or payloads.
SELECT peer_node_id, origin_node_id, group_id, state, attempt_count,
       remote_state, remote_checked_at, last_error_code
FROM log_service_peer_forwarding
ORDER BY created_at DESC
LIMIT 100;
```

The existing Log Service page is unchanged. Peer configuration, progress controls,
manual retry/refresh and authority setup belong to the dedicated Step 9 UI review.

## Filtered-stream safety contract — deliberately not enabled

Arena-filtered routes may omit legitimate original sequence numbers. Receiving
sequence 5 after 2 does not prove that 3/4 are irrelevant. The sender rejects
filtered routes with FILTERED_STREAM_UNSUPPORTED, and Step 5 retains its matching
application gate. The test suite verifies that no network request occurs through
such a route. Event-wide streams are the supported Step 6 mode.

A future filtered-stream proof must bind recipient, authenticated delegated relay,
original node/event, immutable scope generation, contiguous prior watermark and
each omitted sequence to durable authoritative eligibility evidence. It must
preserve whole-group atomicity: a mixed group containing required changes cannot
be silently omitted because another change is outside the arena scope. Missing
history requires snapshot/backfill, never an asserted skip. Proof acceptance and
cursor advancement must commit atomically and be replay/revocation safe.

Implementing/verifying that wire/storage contract remains unchecked in the plan
and carries into cloud subscriptions/bootstrap in Steps 7/8. No skip endpoint or
sequence-check bypass was added. Wider multi-arena deployment remains gated on
that work plus the Step 9 initialization/authority workflows.

## Verification

On 2026-11-24, full Go race tests with local PostgreSQL and HTTP/TLS listeners and
go vet passed. All 16 backend v2 tests passed, including sanitized forwarding
progress and existing Finish/database integration behavior. FE typecheck covers
the optional read contract.

```sh
# From log-services; each integration fixture is a disposable local schema/listener.
LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test -race ./... -count=1
go vet ./...

# From webadmin/server.
V2_TEST_PEER_METADATA=1 npm run test:v2

# From webadmin.
npm run typecheck
```

The real A1/C1/A2 test commits a guarded result at A1, captures it, transports it
through C1, applies it with next-corner projection at A2, then sends a C1 planning
change back to both arenas while preserving execution state/version. Additional
checks cover duplicates/no echo, lost ACK/restart replay, known ordering and
independent destinations, pause/revocation, filtered-route rejection, frozen
destinations, processing limits/backpressure, status failure after acceptance,
strict receipts, verified TLS/no redirects, fresh install/5->6 upgrade and repair.
