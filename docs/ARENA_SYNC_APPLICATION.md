# Incoming scoring application — Step 5 review

Status: implemented behind an opt-in application role. Verification uses temporary
schemas/listeners; active databases, environments and running services are unchanged.
The receiver still acknowledges durable acceptance separately from application.

## Structure and responsibilities

| File | Responsibility |
| --- | --- |
| internal/application/peersync/apply.go | Receipt reconciliation, bounded claims and two-database orchestration. |
| internal/domain/peersync/match_values.go | Event/arena/team relationships and core match value checks. |
| internal/infrastructure/postgres/peer_apply.go | One scoring transaction for effects, audit and receipt. |
| internal/infrastructure/postgres/peer_apply_units.go | Authority locks, scope versions, full-row creation and dependency ordering. |
| internal/infrastructure/postgres/peer_apply_values.go | Strict JSON scalar categories before PostgreSQL conversion. |
| internal/infrastructure/postgres/peer_apply_relations.go | Final transactional prerequisites and existence-only account references. |
| internal/infrastructure/postgres/peer_application_ledger.go | Claims, leases, attempt history, completion and forwarding release. |
| internal/infrastructure/postgres/peer_scoring/0003_incoming_application.sql | Exact write permits, provenance and deterministic corner projection. |
| internal/infrastructure/postgres/migrations/0005_peer_application.sql | Durable incoming execution state and history. |

Application/domain packages remain independent of pgx, River and HTTP. The
existing bounded runtime polls the application ledger alongside capture and
database delivery. The ledger owns application state; it does not create a
second independent retry budget in River.

```go
// ApplyIncoming wires only the ledger and scoring operations needed by this use case.
func ApplyIncoming(ctx context.Context, ledger peersync.ApplicationLedger, scoring peersync.ApplyingScoring) error {
    worker := peersync.Application{Ledger: ledger, Scoring: scoring}
    return worker.Drain(ctx)
}
```

## Atomic scoring effects

For each complete original group, application:

1. Takes the source write-order lock before row/authority locks.
2. Checks for a matching committed scoring receipt; matching replay returns it.
3. Locks origin/event stream progress and requires the next sequence.
4. Checks record bindings, current owner/epoch and expected scope versions.
5. Combines disjoint scope patches into physical rows, validates field/scalar
   contracts and orders actual FK prerequisites plus declared dependencies.
6. Stages only explicitly owned nullable schedule/bracket numbers for unique swaps.
7. Applies exact permitted writes, materializes bracket projections, and validates
   final event/arena/team relationships inside the same transaction.
8. Advances ownership versions/tombstones and origin stream progress, records
   successful audit/provenance and inserts the immutable scoring receipt.
9. Commits everything together. Any failed constraint, relation, audit or projection
   rolls back business data, versions, stream progress, provenance and receipt.

The one-write permit binds entity, operation, exact JSON values, field scopes
and current authority versions. A session flag cannot turn off origin guards.
Unplanned writes to guarded business tables during replica application are
rejected, including secondary trigger/cascade effects that have no explicit
permit. Supported effects must stay transactional; external notifications
belong in durable delivery workflows rather than database triggers.

Partial patches preserve fields owned by other scopes. Creating a missing row
requires a complete row payload and preprovisioned ownership/binding. A partial
update never manufactures a missing baseline record. Deletes retain tombstones;
ordinary later patches cannot resurrect them. Mixed-ownership schedule deletion
and cyclic/unusual FK graphs still require explicit handlers and stop visibly.

Scalar validation rejects coercions such as a JSON string becoming a number or
boolean. PostgreSQL enforces concrete types, ranges, enum values, FKs and unique
constraints. Core match checks additionally protect winner membership, corner
properties, schedule numbers and the maximum three match calls. This is not a
claim that every TypeScript/Zod refinement is reimplemented in Go.

## Prerequisites and identities

Included parent changes are ordered before children; deletes clear children
before referenced parents. Other prerequisites must already exist in the
reviewed baseline or arrive in an earlier group. Missing dependencies wait with
bounded backoff rather than causing partial writes.

Creator/updater/verifier accounts are existence-only references. The worker reads
their IDs for validation; it never imports passwords, changes roles, creates
login accounts or invents a substitute operator. Missing identities wait for
explicit provisioning/baseline work. Single-column same-schema ID foreign keys
are supported; composite, non-ID and cross-schema cases require a handler.

## Cross-arena winner progression

A target corner with a feeder is a deterministic projection of that feeder's
persisted winner. It is not an independent command by the source arena against
the target arena's execution state.

- The feeder must point to one valid corner in the same event, weight, pool and
  schedule type. Multiple feeders for one corner are rejected.
- The persisted winner must be one of the feeder's teams. A null winner clears
  the projected slot; no team is invented for draw/no-winner results.
- The target corner update does not claim target execution ownership or increment
  its execution version. It cannot overwrite the target's scores or status.
- Ordinary corner edits cannot contradict an existing feeder result.
- Changing a progression reference recomputes the old and new slots from the
  current graph. Final transaction values, not intermediate updates, drive it.

The projection is a deferred constraint trigger for local operations. Incoming
application flushes it inside the transaction before validating dependent rows,
so a compound group sees final projected relationships. Failure still rolls back
the whole group. Custom local use cases that need to read a projected slot before
commit must explicitly flush that constraint within their transaction.

The backend Finish repository detects enabled metadata version 3, validates the
next match reference, and lets projection update its slot instead of issuing an
unauthorized target-arena write. Its request/response and confirmation UI are
unchanged. Without enabled peer metadata it uses the previous behavior.

Reopening a match does not automatically discard its persisted winner. Operator
corrections propagate when the winner changes, including null corrections.
Downstream results are not automatically reset or re-scored; operators must
review those consequences, consistent with the existing manual completion flow.

Bracket topology must remain stable while execution is delegated. Redrawing or
changing progression/arena ownership requires coordinated fencing and baseline
work before further execution, not an ordinary uncoordinated planning edit.
Date/session/number changes do not alter bracket topology.

## Audit and echo prevention

Root and projected effects receive local successful rows in logs plus private
log_service_peer_effects provenance tied to original node/group identity. Audit
payloads redact password/token/secret/cookie/authorization keys recursively.
Original business values remain intact in their protected scoring records.

The logs still feed existing direct database integrations. These local audit IDs
are not new peer change identities: permitted replica/projection writes bypass
local-origin fact creation and therefore do not create new peer groups. All
peer forwarding preserves the received original identity.

For an originating transaction, logs.processed still waits for captured direct
and peer obligations. Replica audit rows have their own local database-copy
obligations; original-group forwarding/application progress remains in the peer
ledger. Neither flag means every node in the network has applied the change.

## Claims, retries and crash recovery

An incoming execution claim has a unique identity and a 45-second lease. Default
maximum actual executions is three, stored per application record. The claim
counter/history is separate from the spent execution counter.

| Outcome | State / budget |
| --- | --- |
| Missing predecessor, ownership baseline or prerequisite | waiting_predecessor; no execution attempt spent. |
| Temporary storage/transaction failure | Retry with bounded backoff; spends one attempt, stops at three by default. |
| Owner/epoch/version/unique conflict | conflict; requires a reviewed repair. |
| Incompatible schema/business data | needs_attention; no blind repeating of permanent errors. |
| Expired execution without committed receipt | Interrupted history; spends an execution and retries within budget. |
| Matching committed scoring receipt | applied; release blocked forwarding atomically in the service database. |

Wait/retry backoff starts at five seconds and caps at 300 seconds. Known unresolved
earlier groups block their origin/event stream; independent streams can continue.
Global pause prevents new claims and allows already active work to finish.

Every tick first checks ambiguous work against committed scoring receipts. If
the scoring commit succeeded but its service completion was lost, recovery marks
applied without redoing effects—even after the attempt budget was exhausted.
Reconciliation rotates through bounded batches so old unresolved entries do not
starve newer ambiguous completions. Stale failures cannot downgrade applied work.
A receipt identity/digest mismatch is an integrity alarm, not permission to replay.

Completion and forwarding release commit together in the service database.
Forwarding becomes queued only after verified scoring success; actual peer
network sending remains Step 6.

Step 6 now implements opt-in event-wide sending and read-only remote receipt
observations; see [forwarding and recovery](ARENA_SYNC_FORWARDING.md). Application
completion continues to release frozen work rather than performing network I/O
inside a scoring transaction.

## Stream restriction before filtered delivery is implemented

Application currently requires complete event-wide origin streams. Arena-filtered
routes legitimately omit global origin sequence numbers, which cannot be treated
as lost messages. Narrow inbox acceptance still exists, but the application role
refuses active arena-filtered route/grant configuration.

Steps 6/7 must introduce reviewed filtered-stream ordering/skip proof or an
equivalent authorized cursor contract before narrow application can be enabled.
Do not remove the sequence check or silently skip a gap to make a queue move.
The initial all-arenas-per-event topology remains supported by this application
contract. Scope changes require explicit historical baseline/backfill handling.

## Startup, migrations and configuration

```dotenv
LOG_SERVICE_PEER_APPLY_ENABLED=false
```

This role is independent of listener enablement: an installation may stop new
network admission while draining an existing inbox. It also requires global
processing enabled and the existing source-runtime settings/stable encryption
key. No Redis, new dependency or additional process is required.

Service migration 0005 adds incoming attempt/lease recovery fields and the attempt
history table, bringing managed service tables to 25. Scoring metadata migration
0003 adds contexts, exact permits, effect provenance and projection functions.
Previous migration files remain unchanged. No public scoring entity or Prisma
business model changed, so no npm publication/version update was needed.

When application is explicitly enabled, startup checks the scoring business/audit
foundation and runs the embedded source metadata initializer before verification.
Only worker-owned infrastructure is installed/upgraded. It takes the write-order
lock and versioned installer lock; it never installs business models, enables
guards, assigns owners or declares a baseline ready. Missing durable metadata or
unrecognized drift requires recovery, not empty recreation.

Runtime startup independently registers the configured source in the service
ledger, even when no direct database integration exists. Repeat registration
preserves the stored identity name and baseline state; registration does not
declare initialization complete. Replica audits with no selected database
destination can therefore be explicitly ignored/acknowledged without a foreign-key
failure or a dummy integration.

The configured source identity, source control identity and service local-node
identity must match before claims are taken. Runtime credentials need the reviewed
source DML/audit/metadata permissions; installation additionally needs schema,
function and trigger privileges. Keep those permissions explicit in deployment.

Deploy the backend Finish change before enabling metadata version-3 behavior.
Upgrade nodes together with peer mode off, provision/fence ownership and the
baseline, then enable the role. Existing captured groups from older experimental
corner-write behavior need explicit reconciliation rather than silent conversion.
UI provisioning, coordinated arena transfer and operator retry controls remain
Step 9; full supervised rollout/runbooks remain Step 11.

## Remaining activation constraints

- New IDs require bindings/ownership before creation. Current draw creation uses
  unassigned arenas; planning initialization and later execution assignment must
  be supported by the Step 9 activation workflow before that flow uses guards.
- Shared cross-event catalog ownership, authority transfer and restoration need
  explicit baseline/coordination policies; arrival time never decides ownership.
- The existing 256-change/1 MiB protocol bounds still apply. Per-row snapshots are
  bounded to 1 MiB and aggregate before/final/reference reads to bounded batches.
  High-volume draw/schedule flows need compatibility/resource checks before activation.
- Missing identities, unsupported dependency cycles or schema mismatches remain
  visible waiting/conflict/attention states. No automatic account creation or
  destructive resynchronization is performed.
- Worker-owned peer objects must be preserved when preparing future Prisma
  diffs/business migrations. Deployment tooling must exclude/retain them rather
  than applying an unreviewed generated drop plan.
- UI notifications, peer sending and cloud subscriptions remain later steps.

## Verification

Verified on 2026-11-24: the full Go race-enabled suite with local PostgreSQL,
`go vet ./...`, backend build/typecheck and all 15 v2 tests passed. Documentation
links, code fences and Go formatting were also checked. Application remains
disabled in the active environment.

```sh
LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test -race ./... -count=1
go vet ./...
```

Backend verification, from webadmin/server in the shared workspace:

```sh
V2_TEST_PEER_METADATA=1 npm run test:v2
```

The additional backend test loads the Go SQL assets from the sibling repository
(or V2_PEER_MIGRATIONS_DIR) into a disposable schema. It exercises the actual
Finish repository, target-arena ownership and rollback on a projection-audit
failure. It is opt-in when that sibling repository is unavailable.

PostgreSQL checks cover atomic projection, replay/no echo, multi-row rollback,
missing identity, complete parent/child creation, tombstones, unique number swaps,
out-of-order arrival, waits without spending attempts, retry exhaustion with a
committed receipt, stale completion fencing and rejected secondary business
side effects, and peer-only audit ingestion without database destinations. All
fixtures are temporary. Active databases and running services
are not migrated or restarted by these tests.
