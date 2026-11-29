# Cloud relay and catch-up — Step 7

Step 7 accepted 2026-11-27. The later [Step 8 review](ARENA_SYNC_SNAPSHOTS.md)
implements the snapshot/backfill and retention work referenced below, with separate
default-off activation. The Step 7 baseline provisioning assertions remain trusted
test/provisioning helpers and do not replace that confirmed recovery workflow.

Status: implemented for complete-event subscriptions, as confirmed by the user.
Cloud publication/retrieval remain independently opt-in. Verification uses
isolated local schemas/listeners; active databases, settings and services have
not been migrated, restarted or enabled.

Centralized nodes upload through the Step 6 sender and retrieve the cloud feed
through outbound requests. C1 and C2 do not need a direct route or an inbound
listener reachable from the cloud. The cloud applies each original group before
publishing it. A cloud conflict blocks the affected original stream; unrelated
streams can progress. No cloud-originated command/write UI was added.

## Structure and dependency direction

| File | Responsibility |
| --- | --- |
| internal/domain/peersync/feed.go | Cursor, receipt, page and complete-event invariants. |
| internal/application/peersync/pull.go | One recoverable read/acknowledge stage and narrow ports. |
| internal/infrastructure/postgres/cloud_publish.go | Generation provisioning and commit-ordered publication. |
| internal/infrastructure/postgres/cloud_authorize.go | Live subscriber credential, grant and generation authorization. |
| internal/infrastructure/postgres/cloud_feed.go | Bounded reads and monotonic subscriber receipts. |
| internal/infrastructure/postgres/cloud_pull_config.go | Protected local connection/generation snapshot. |
| internal/infrastructure/postgres/cloud_pull_ledger.go | Claims, attempts, backoff and acknowledgment markers. |
| internal/infrastructure/postgres/cloud_pull_receive.go | Atomic page reception and contiguous applied progress. |
| internal/infrastructure/postgres/cloud_pull_remote.go | Current connection authorization and secret resolution. |
| internal/infrastructure/postgres/cloud_pull_runtime.go | Independent outbound loop, readiness and shutdown. |
| internal/infrastructure/postgres/cloud_progress.go | Safe bounded management read models. |
| internal/infrastructure/peerwire/json.go | Strict shared JSON boundaries without HTTP/SQL dependencies. |
| internal/infrastructure/peerclient/feed.go | Bounded HTTP/TLS page and receipt exchange. |
| internal/presentation/peerhttp/feed.go | Exact query/body admission and bounded long polling. |

Application/domain code stays independent of pgx, HTTP and River. The existing
receiver's transaction helper is shared by POST acceptance and whole-page
reception; it preserves identity collision, local-origin and routing rules.
Scoring application continues through the Step 5 use case.

```go
// RetrieveOnce wires only the ledger and remote operations this use case needs.
func RetrieveOnce(ctx context.Context, ledger peersync.PullLedger, remote peersync.PullRemote, workerID string) error {
    worker := peersync.Puller{Ledger: ledger, Remote: remote, Worker: workerID}
    return worker.Once(ctx)
}
```

Do not combine reception with scoring application or make network calls inside a
scoring transaction. A download can be durable while its scoring application is
waiting or conflicted; its reception receipt remains recoverable.

## Publication and ordering

Completion publishes eligible event groups in the same service transaction that
records local application and releases LAN forwarding. A bounded repair pass
publishes previously applied but unpublished groups after interruption/upgrade.

Publication serializes on a service-schema lock and locks subscription rows in
stable order. It increments next_position and inserts feed membership in the
same transaction. No sequence/identity or device timestamp is a commit cursor.
Failed publication rolls back the counter, membership and service completion;
the scoring receipt permits completion recovery without repeated business effects.
Known earlier unpublished original groups prevent later original groups overtaking.

Each subscription has its own contiguous feed positions, unrelated to an
original node's sequence. The feed includes already-known groups when appropriate,
including a subscriber's own uploaded changes. Local identity/digest checks
deduplicate them; they are never re-originated or forwarded back to the immediate
sender/original node. A page never splits a group or silently omits a position.

Disabled subscriptions retain their generation's feed membership while retrieval
is paused. Revocation ends future membership and access. New subscriptions or
replacement generations do not automatically receive already published history.
That requires the explicit baseline/backfill workflow in Step 8.

## Reception, application and acknowledgment

| Position | Meaning |
| --- | --- |
| Cloud published | Feed entry committed after cloud scoring application. |
| Cloud issued | A bounded authorized page was constructed; delivery is not yet acknowledged. |
| Centralized received | All groups, inbox/provenance, local forwarding obligations and page positions committed locally. |
| Centralized applied | Every position through this point has committed local scoring application. |
| Cloud received/applied receipt | Last monotonic cursor pair durably acknowledged by that subscriber. |

The local ledger commits whole-page reception atomically. A later invalid group
rolls back earlier new groups and the cursor. Existing matching groups are reused;
identity/content collisions fail visibly. Pulled groups retain accepted_pull_id
provenance and the frozen local grant/connection revision.

The next work unit sends a receipt for locally durable received/applied positions.
After a crash between local reception and acknowledgment, a new worker sends the
receipt rather than redownloading or inventing replacement group identities.
After a lost acknowledgment response, exact receipt replay is idempotent. Stale
claims cannot downgrade newer work or advance a different generation.

Scoring completion advances applied_position only through contiguous locally
applied feed membership. A blocked earlier application prevents the applied
watermark advancing even if another original stream applies a later entry.
Reception can continue independently. The cloud rejects receipts beyond issued
history and prevents older receipt retries from regressing stored progress.
Acknowledgments never authorize pruning by themselves in this phase.

logs.processed retains its existing captured-obligation semantics. Upload
acceptance does not promise cloud publication or application by every subscriber.
The independent cursor/receipt views are the evidence for those later stages.

## Authentication, scope and generation changes

Subscriptions authorize explicitly selected complete events. They do not imply
trust in arbitrary original nodes: incoming grants must also explicitly delegate
every origin whose groups the subscriber is allowed to receive. Missing origin
delegation rejects the page; it does not silently skip an entry.

Reads and acknowledgments recheck current peer/credential state, expiration,
subscription generation, frozen event scopes and active grants. The client also
checks its frozen endpoint/credential/configuration and reauthorizes received
groups against the current local cloud grant. Network secrets, endpoints, grant
snapshots and business contents are excluded from status responses.

Changing scopes in place produces SUBSCRIPTION_CHANGED. Revoke the old generation
and provision a new one; the old cursor never automatically upgrades. New
generations default to snapshot_required until a trusted baseline/backfill is
established. The internal provisioning helpers are for reviewed administrative
setup/tests, not public endpoints accepting an operator-supplied baseline bypass.
Their baselineReady assertion does not perform a snapshot.

If required history is unavailable, reads return an empty snapshot_required page
with the original cursor unchanged. The client stops that pull and preserves its
data/cursors. There is no automatic cursor reset, history deletion or destructive
resynchronization. Scope revocation immediately prevents subsequent admission;
already admitted operations retain their captured authorization boundary.

Arena/table filtering and skip proofs remain deferred. Both cloud publication
configuration and reception require complete-event scopes. Whole-event sharing
does not resolve the shared-catalog ownership, new-record binding or authority
transfer constraints documented in [incoming application](ARENA_SYNC_APPLICATION.md).

## Peer API

The existing upload/receipt endpoints remain compatible. Two opt-in cloud routes
are added; see the [OpenAPI document](PEER_API.openapi.json):

```http
GET /v1/sync/feed?subscription_id=<id>&generation=1&after=0&groups=32&bytes=4194304&wait=4
Authorization: Bearer <recipient-issued peer credential>

POST /v1/sync/feed/acknowledge
Content-Type: application/json
Authorization: Bearer <recipient-issued peer credential>

{
  "received": {"subscription_id": "<id>", "generation": 1, "position": "12"},
  "applied":  {"subscription_id": "<id>", "generation": 1, "position": "10"}
}
```

Every read query key is required exactly once. No GET body is accepted. Pages
contain at most 32 groups and 4 MiB of encoded JSON. The requested byte budget
must accommodate one maximum group. Cursor strings use canonical decimal
positions bounded to JavaScript's safe integer range and belong to one generation.
Receipt bodies are limited to 4 KiB. Duplicate, unknown, case-mismatched, null and
trailing protocol fields are rejected before storage mutation.

Global pause stops new page reads/uploads/pull claims. Receipt metadata checks
and acknowledgments may complete while paused. Native HTTPS and normally verified
certificates are supported. Public cloud destinations require HTTPS even if LAN
HTTP is enabled. Explicit loopback HTTP remains available for isolated development;
a cloud HTTP listener must bind loopback behind a TLS proxy. Existing local UI/BE
HTTP behavior is unchanged.

## Resource, health and lifecycle boundaries

Long polling waits at most four seconds and releases database transactions and
authorization locks between checks. At most two feed requests can be active,
leaving receiver capacity for uploads and receipt checks. Bodies, headers,
connections and request duration retain the bounded Step 6 transport policy.
Publication supports at most 256 unrevoked subscription generations; retire unused
generations instead of growing unbounded work in a scoring completion transaction.

One independent pull loop handles one unit at a time. Remote outages/backpressure
wait with capped exponential backoff and jitter, outside the default three-attempt
protocol-processing budget. Invalid responses stop at that budget; permanent
authorization/configuration failures need attention. Successful stages reset the
consecutive processing-failure budget. Per-cloud state stays durable across restart.

Startup validates role flags, transport and the configured local capability before
exposing the cloud interface. Worker readiness describes local storage/capability
availability; an offline cloud does not make a healthy local process a restart
candidate. Incompatible local storage/configuration reports unavailable health;
record-specific waits/attention remain visible separately.

On shutdown, request contexts cancel long polls, background loops stop admitting
work and join, then transports and database pools close. Interrupted claims keep
their identities/history and recover after the lease. Tests verify canceled polls
release admission promptly and idle polls do not starve uploads.

These bounds support the existing resource-conscious design; the full shared
3 GB deployment benchmark remains Step 12. Retention and disk limits are Step 8.

## Configuration, migration and activation limits

```dotenv
LOG_SERVICE_PEER_CLOUD_ENABLED=false
LOG_SERVICE_PEER_PULL_ENABLED=false
```

Cloud publication requires cloud capability, the peer listener and incoming
application enabled, plus the existing source settings/encryption key. Centralized
retrieval is independent of listener enablement and requires centralized capability,
an explicit peer credential, inbound origin grant, fixed pull configuration and
reviewed baseline. Existing sender/upload configuration is reused. All flags stay
false in the environment/Ansible examples until explicitly configured.

Service migration 0007 adds pull configurations, membership and attempt tables,
plus publication/generation metadata: 28 managed service tables in total.
Fresh install, 6->7 upgrade, failed-upgrade rollback, repeat startup and index
repair are tested. Missing durable peer history requires restoration; it is never
silently recreated empty. Earlier migration files remain unchanged.

No public scoring entity, Prisma business model or scoring metadata migration
changed. No scoring-entities release/dependency bump is needed. This work includes
the embedded service migration but does not apply it to the active installation.
An older executable must not operate a database upgraded beyond its known schema.

Activation still requires existing consistent identity/ownership/data baselines.
Step 8 automates snapshots, backfill and retention; Step 9 supplies configuration,
retry and conflict UI. No public provisioning shortcut was added. Cloud operator
commands and scoring UI notifications remain later work.

## Operator visibility

Private GET /v1/status adds cloud_subscriptions and cloud_pulls, each bounded to
100 safe rows. They show publication/issued/reception/application positions,
acknowledged positions, generation, enabled/revoked/baseline state, attempts,
connection waits, next poll and safe error codes. The existing v2 proxy/Swagger
and FE read contract preserve these optional fields and still accept older
service responses. The existing page layout is unchanged until Step 9.

Pull needs_attention describes retrieval/protocol state. Scoring conflicts remain
in log_service_peer_applications; an applied watermark behind reception can reflect
those conflicts or missing dependencies. The phase does not claim to provide the
future per-record conflict-management UI.

## Verification

Verified on 2026-11-27: full Go race-enabled tests with local PostgreSQL and HTTP/TLS
listeners, Go vet, backend build/typecheck, all 17 backend v2 tests and FE typecheck
passed. Documentation links, formatting and OpenAPI envelope alignment also passed.
The tests include:

- C1 -> cloud -> C2 with no usable C1/C2 route, including offline catch-up,
  original identity preservation, winner projection and reverse planning.
- Applied-before-publication gating, concurrent commit order and publication rollback.
- Whole-page reception rollback, independent reception/application positions and
  lost subscriber ACK/restart recovery without duplicate inbox effects.
- Live scope/generation revocation, unissued receipt rejection, monotonic ACKs and
  explicit snapshot-required baseline gates.
- Strict page/query/receipt decoding, public HTTP rejection, bounded long-poll
  admission, cancellation and ordinary upload capacity.
- Migration compatibility/recovery and safe optional status proxy fields.

```sh
# From log-services; integration fixtures use disposable local schemas/listeners.
LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test -mod=readonly -race ./... -count=1
go vet ./...

# From webadmin/server.
V2_TEST_PEER_METADATA=1 npm run test:v2

# From webadmin.
npm run typecheck
```

Keep the pinned dependencies and a complete module cache for offline verification.
The interrupted temporary cache had missing embedded River SQL; verification used
the existing complete local cache without modifying dependency versions.
