# Delivery, initialization and recovery

The executable now runs database delivery as well as management. Redis is not
required. River stores scheduling state in the dedicated service PostgreSQL
database. The delivery/attempt ledger remains the authority for progress and
retry limits.

## Operator workflow

1. Configure and test a destination, select tables and save its revision.
2. Choose **Actions → Initialize and enable**. Review the destination, selected
   tables and revision, then confirm. This replaces the selected destination
   tables with a consistent source snapshot. Required parent rows are added if
   missing, with user passwords blanked; existing unselected rows are retained.
3. Bootstrap changes from `copying` to `ready`, then **Enabled** becomes **Yes**.
   Failed initialization rolls back destination changes and remains disabled.
   Hover the bootstrap status for its safe failure message and retry initialization
   after repairing the schema/permissions.
4. Enable global processing. **Running** means the live runtime is ready and
   processing was requested. **Paused** stops new ingestion/execution; active work
   may finish. **Degraded** means a requested runtime cannot currently access its
   source capture or service storage. The page reports the safe reason.
5. Watch **Recent delivery progress**. A temporary failure retries up to the
   revision's configured total attempts (default three). Permanent errors, or
   exhausted attempts, become `needs_attention`. Repair the destination and
   confirm **Retry** to start a new attempt cycle for the whole source transaction.

Disabling an integration stops **new routing**. Captured obligations still finish
against their original immutable revision when global processing is enabled.
Re-enabling uses a new snapshot to cover its disabled interval. Initialization
refuses to replace a destination with unresolved obligations; finish/repair its
backlog first. Editing configuration remains disabled while initialization runs.

## Installation and configuration

Scoring package **1.0.17** publishes `logs.processed` and the internal source outbox
schema/install SQL. The frontend and backend use this version. The backend's
`20261122000000_log_delivery` migration installs the column, outbox and capture
functions/triggers. Apply backend migrations before starting delivery. These are
scoring-owned changes; the service does not migrate business schemas itself.

The service automatically installs its own migration **0002** for transaction
identities and frozen dependencies. Run the existing command:

```sh
./bin/log-services -env-file .env serve
```

Keep the configured source ID, encryption key and database credentials stable.
The source connection now needs SELECT on supported business/identity tables,
logs and the source outbox, UPDATE of `logs.processed`, and UPDATE of the outbox's
`captured` flag. A catalog-only read role is insufficient. Source snapshot queries
run in an explicit read-only transaction even though the runtime can acknowledge
logs. Destination credentials need compatible business tables, SELECT/INSERT/
UPDATE/DELETE grants, schema usage, and permission to create/use its receipt table.

All control actions remain behind backend super-admin, session and CSRF checks.
The browser never receives management tokens, encryption keys, connection
passwords, captured row snapshots or audit payloads.

## Commit/copy boundary

`scoringTransaction` acquires advisory lock **684261935 before any row/event
locks** in every v2 write transaction. Statement-level business-table triggers and
an audit insert guard use the same lock. This serializes audited source writes,
so an outbox sequence cannot overtake an earlier still-open business transaction.
Reads remain available.

The API waits at most five seconds for this initial lock and returns a retryable
503 if initialization is holding it. Failed audit logging has a separate 250 ms
lock deadline before using its existing private durable fallback file. Direct
SQL writers must change business rows and append their success audit in the same
transaction and follow the same lock order; unaudited writes are not synchronized.

An AFTER INSERT trigger on successful source audits freezes the row and reachable
foreign-key prerequisites **in that same transaction**. It stores the real
PostgreSQL transaction identity. The worker never infers transaction membership
from a request ID or a timestamp. Failed audits are excluded. Identity/audit/
service tables are not routed as business changes.

Initialization takes the same exclusive source lock on a dedicated session, waits
for preceding writers, routes all already committed outbox transactions to their
existing destinations, then opens a repeatable-read source snapshot. The new
integration remains disabled until copying and its service-state commit succeed.
New writes cannot appear between that snapshot and activation. Closing the source
session releases the write pause on error or shutdown.

Successful logs that predate transactional capture receive explicit ignored
historical-baseline receipts before their processed flags are acknowledged. This
is baseline membership, not a timestamp cutoff. Failed historical logs remain
unprocessed. New unsupported/unselected changes receive an ignored receipt and
have no destination obligations.

## Runtime and transaction patterns

`internal/application/synchronization` owns the source/ledger ports and the
capture/acknowledgment orchestration. `internal/domain/source` and `delivery` own
plain persisted models. PostgreSQL adapters implement database-specific snapshot,
foreign-key, lease and transaction behavior:

- `sync_source.go`: oldest visible source transaction, captured marker and success
  acknowledgment. `captured=true` means the service ledger accepted the change;
  it does not mean delivery completed.
- `sync_ledger.go`: immutable receipt membership and atomic River job insertion in
  one service transaction. Destination sets are fixed at capture time.
- `sync_runtime.go`: source readiness, one process lease, a bounded ingestion loop,
  one River execution worker and reconciliation of scheduler gaps.
- `sync_bootstrap.go`: explicit activation, consistent source snapshots, target
  replacement and disable-new-routing semantics.
- `sync_target.go`: typed parameterized row writes, missing prerequisites, nullable
  cycle restoration, unique schedule-number staging and child-first deletion.
- `sync_delivery.go`: strict destination ordering, attempt claims, failure
  classification, atomic result recording and operator retry cycles.

For example, ingestion follows this reusable application pattern:

```go
// Capture commits receipts, destination revisions and jobs before acknowledging capture.
if err := ledger.Capture(ctx, group); err != nil { return err }
if err := source.MarkCaptured(ctx, group); err != nil { return err }
```

A crash between these commits repeats Capture safely through `(source_id,log_id)`
uniqueness. Source `processed` becomes true only after **all captured destinations**
succeeded, or the receipt was intentionally ignored. A crash between source
acknowledgment and its local marker repeats the source update safely.

For target execution, all selected root changes in a source transaction are
applied together. Missing prerequisites are inserted without overwriting existing
unselected parent rows. Nullable cycles are temporarily broken and restored
inside the same transaction. Match schedule numbers/bracket numbers are staged
before final values, so batch rearrangements preserve their unique constraints.
Mandatory cycles need a dedicated handler and stop with an actionable failure.

The destination `log_service_applied_logs` primary key is `(source_id,log_id)`.
Each receipt and its row effect commit together. A replay after the target commits
but before the service records success finds those receipts and does not reapply
updates or trigger their side effects.

## Retries, ordering and shutdown

Application attempts include the initial execution. Paused work and work waiting
behind an earlier unresolved transaction do not spend attempts. Temporary network,
serialization, deadlock and availability failures use capped exponential backoff.
The default delays begin at five seconds and cap at 300 seconds. A revision can
change these settings for future captured work.

Missing tables, incompatible data/constraints or denied permissions require
attention immediately. An unresolved earlier transaction blocks that destination;
another destination can continue. Manual retry increments `retry_cycle`, resets
its current attempt count and preserves earlier attempt rows.

An execution claims a durable attempt with a 45-second lease before network I/O.
Normal delivery is bounded to 30 seconds. Lease-expired attempts are recorded as
interrupted and consume their attempt. Completion is fenced by attempt identity
and lease. River can recover a process-lost job after its three-minute stuck-job
threshold; reconciliation also repairs absent scheduler jobs from the ledger.
Scheduler retries never reset the application's attempt history.

Only one runtime owns a service-database process lease. Connections and execution
remain bounded: service pool three, source runtime pool two, catalog pool one,
one execution worker, and transient target connections. PostgreSQL/River also
use small dedicated coordination/listener connections. The process cancels and
drains workers before releasing pools during shutdown.

The Ansible example can install a systemd supervisor when `log_services_start:
true` is supplied. It uses the same protected environment file and restarts on
failure. Deployment remains opt-in; no production host was deployed in this task.

## Verified behavior and remaining limits

Live local checks passed consistent initialization/activation, create/update/delete,
pause/resume, skipped failed audits, blank password prerequisites, all-destination
source acknowledgment, multi-row rollback, permanent-error attention/manual retry,
and replay after a simulated lost acknowledgment without duplicate side effects.
Go tests cover the three-attempt limit, pause without attempt spending, new manual
cycles, interrupted leases and migration repair. Backend v2 integration tests
passed with the new capture triggers; shared package checks passed before publish.

Material limits and follow-ups:

- Snapshot memory is capped at 64 MiB. A source transaction is capped at 5,000 logs
  and 64 MiB captured data; a trigger dependency graph is capped at 4,096 rows.
  Exceeding a limit fails visibly without acknowledging data. Large installations
  need streaming/copy batches before increasing those limits.
- Global source write serialization and the bootstrap write pause are deliberate
  consistency costs. Keep write transactions short. Reads stay available.
- Captured changes and receipts need a retention/archive policy; none are silently
  removed. The failed-audit fallback file is outside this success-only worker.
- Changing the destination of existing failed obligations is not implemented.
  Repair their retained revision/target first; editing configuration affects new
  work and does not silently retarget the backlog.
- Identity tables are prerequisite-only and use blank passwords for newly inserted
  users. Full account/session replication and external API destinations are deferred.
- No constraints are disabled and no `TRUNCATE CASCADE` is used. An unselected child
  that prevents selected-table replacement causes a rollback, requiring an explicit
  operator decision rather than deletion of unselected data.
- Complex custom non-null cycles, unusual composite foreign keys and generated/
  trigger-managed business rules need explicit supported handlers and tests.
