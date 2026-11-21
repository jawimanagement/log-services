# Log Service model draft

This draft covers PostgreSQL destinations, operator controls and incoming
scoring changes. The database connection form will require a successful test
before saving a destination. API integrations are a later phase.

## Review decisions

- One stable source identity represents one scoring installation.
- An integration receives incoming changes after a consistent initial copy.
- Only successful source logs with `processed = false` enter the delivery flow.
- Capture committed, visible records oldest first by `created_at, id`.
- Three total attempts include the initial attempt. Retry settings live in the database.
- Each destination has independent progress. All its required deliveries must
  succeed before a source log is acknowledged as processed.
- Enable/pause is persistent. Pausing stops new processing and lets active work finish.
- Table selection is per destination. New destinations and revised table selections
  affect future routing. Captured deliveries retain their original obligations.

## Ownership and dependency direction

Go packages under `internal/domain` contain plain types. Identifiers are
26-character ULIDs, consistent with scoring IDs. Worker timestamps use
`time.Time` and PostgreSQL `timestamptz`. The source adapter converts scoring's
Unix-millisecond timestamps at its boundary.

Application packages will own use cases and the interfaces those use cases
consume. PostgreSQL adapters will own queries and transaction mechanics.
River adapters will schedule durable work by delivery ID and retry cycle.
HTTP handlers will own request validation, authentication and safe response DTOs.

Database secrets and complete source row snapshots must be excluded from HTTP
list responses and operational logs. Connection models are persistence-only.
Passwords use authenticated encryption with a key supplied through environment
configuration. The SQL draft stores ciphertext bytes.

## Source and capture

`log_service_sources` identifies the configured scoring database. Source
connection credentials remain in the process configuration.

`source.AuditLog` mirrors the scoring log, including the proposed
`processed` flag. The flag defaults to false in both the shared Zod schema and
Prisma. The backend schema proposes an index on status, processed, created_at
and id. Neither the scoring business model nor its success/failure status
is replaced by a worker status.

`log_service_log_receipts` records a successful source log once, uniquely by
source ID and log ID. It stores:

- The immutable audit snapshot and source record reference.
- A captured row change, or a deletion key.
- The durable ingestion sequence.
- Its pending/completed/ignored status and any ignore reason.
- Completion and source-acknowledgment times.

Audit payloads redact passwords and have different shapes across operations.
They act as change triggers. The materializer reads the current source row
once and saves that exact delivery payload. Retries use the captured payload.
This describes synchronization of current database state. Historical audit
payloads do not form a complete transaction replication protocol.

Failed source logs are excluded. Successful historical records and unselected
tables receive an explicit ignored receipt during capture/baseline handling.
That receipt can be acknowledged as processed without creating delivery jobs,
preventing unselected oldest records from being polled indefinitely.

The receipt and all destination delivery obligations are inserted in one
service-database transaction. Only a completed or ignored receipt can set the
source log's processed flag. If the worker crashes before recording that
acknowledgment locally, it repeats the source update safely.

Source timestamps and ULIDs are selection keys rather than commit cursors.
A late-committing transaction must remain discoverable. Baseline membership
needs a consistent copy/capture handoff; a timestamp cutoff alone is insufficient.
The source initialization and destination bootstrap timestamps are operational
metadata, not permission to discard older-looking incoming logs.

## Database integrations

`log_service_external_databases` owns the operator-visible destination name,
source, enabled state and current revision.

`log_service_database_revisions` stores a verified configuration snapshot.
It includes the host, port, database, username, encrypted password, TLS mode,
connection timeout and retry policy. Previous revisions remain referenced by
existing deliveries so editing a connection does not silently retarget work.

`log_service_database_tables` belongs to a revision and stores the selected
source schema/table pairs. Phase one expects the same schema and table names
in the target. Selections must come from the supported source-table catalog.
The worker's own control, receipt and audit infrastructure is excluded from
business-data delivery to prevent loops.

`log_service_database_connection_tests` records a short-lived validation
result. A keyed fingerprint binds the result to the exact connection and
table selection. Saving a revision consumes a matching passed test that
has not expired. Changing the password, host or selected tables requires
another test. Failed tests retain sanitized error information and create
no enabled integration.

`log_service_database_bootstraps` tracks initial copying and the transition
into incoming-change delivery. Its states are required, copying, catching_up,
ready and failed. A connection test does not replace the bootstrap.
Copies and replay must coordinate with concurrent scoring writes.

## Deliveries and attempt budget

`log_service_deliveries` is unique per receipt and database integration.
It references the immutable integration revision, including its retry settings.

The normal state sequence is queued → processing → succeeded. A temporary
failure becomes retry_waiting, then processing again. A permanent failure or
an exhausted attempt budget becomes needs_attention.

Retry policy defaults are:

- `max_attempts = 3`, counting the initial attempt.
- `initial_delay_secs = 5`.
- `max_delay_secs = 300`.
- Exponential backoff with jitter in the application retry policy.

Configuration lives in the service database. A new revision can change the
policy for future deliveries. Applying changed retry settings to an existing
backlog needs an explicit application operation.

`log_service_delivery_attempts` preserves every execution. The unique
delivery/cycle/attempt number prevents duplicate attempt allocation. At most
one attempt can be running for a delivery. An expired lease is marked
interrupted and consumes its attempt. A stale worker must match the current
attempt ID before it can acknowledge completion.

Manual retry increments `retry_cycle` and resets the current cycle's attempt
count. Earlier attempt rows remain available. A permanently failed delivery
can require attention after its first attempt. Waiting for paused processing
or a dependency does not consume an attempt.

River stores scheduler state and wakes the worker. The delivery ledger is
the business authority for attempts, completion and the three-attempt limit.
River job execution must not introduce a second retry loop that silently
exceeds that limit.

## Ordering and crash recovery

The initial execution policy is strict oldest-first within each destination.
An unresolved earlier delivery blocks that destination; another destination
can continue. The stable receipt sequence controls this order after capture.

Handlers must check foreign-key dependencies before executing a delivery.
A source transaction can contain several related changes. In particular,
mutually referenced records can require a shared destination transaction.
The existing audit request ID is correlation metadata and must not be assumed
to prove a source database transaction boundary. These handlers and their
grouping rules will be designed before worker execution is implemented.

`log_service_applied_logs` lives in each destination and is unique by source
and log ID. The destination data change and this receipt commit together.

If destination delivery succeeds but acknowledgment in the service database
fails, the retry detects the existing destination receipt and completes the
service delivery without applying the change again. Multiple destination
databases have independent transactions. Failure in one does not roll back
a different destination's committed data.

## Enable/pause and health

`log_service_control` is a singleton and defaults to disabled. It stores the
operator setting and the scoring user ID that changed it.

`log_service_worker_heartbeats` records a process identity, version, observed
state, last heartbeat and sanitized failure information. The UI derives
offline/stale health from heartbeat age. Desired enabled state and observed
running state are separate so a paused or crashed process is not mislabeled.

The service starts with small bounded connection and execution pools.
Counters shown in the admin page are queries over delivery state.

## Automatic installation and startup

The executable embeds versioned migrations for its own tables and invokes
River's migration mechanism for its job tables. Operators supply database
connection settings. Startup checks the migration history and schema before
starting delivery.

The lifecycle is starting → installing → paused/running. Installing applies
to fresh installations and upgrades with pending migrations. An existing
installation with an up-to-date schema moves directly to its persisted
enabled/paused state. A fresh installation defaults to paused for integration
setup.

An exclusive database migration lock prevents concurrent processes from
installing the same migrations. Only successfully completed migrations are
recorded as applied. Startup also checks required schema objects so a missing
table does not pass as healthy merely because migration history is current.
Missing or damaged objects require an explicit repair migration or verified
repair procedure; the service reports degraded if it cannot repair them safely.
An installation never drops and recreates an existing business table to
satisfy a schema check.

The status endpoint exposes installing from in-memory startup state while
the heartbeat table is being created. Readiness remains false until migration
and schema verification succeed. A migration failure reports degraded with a
sanitized error and keeps delivery unavailable. After an interrupted install,
the next startup resumes through the migration runner's recovery rules.
Migrations requiring nontransactional operations need their own restart-safe
recovery.

This installation lifecycle belongs to the service database. Scoring schema
changes are owned by the scoring package and backend migrations. Destination
business schemas are checked during connection testing and bootstrap.

## SQL constraints and review scope

`schema/service.sql` is the proposed service database model.
`schema/destination.sql` is the destination receipt model.
They are review drafts for future versioned migrations.

The source processed change is drafted in the shared package and backend
Prisma schemas. Existing source records will receive the database default
during migration; the baseline procedure must classify existing successful
logs before enabling incoming-change processing.

The application must enforce cross-record rules that SQL alone cannot express:

- A receipt is completed only when all assigned deliveries have succeeded.
- A destination, its tested configuration and its receipt belong to the same source.
- Only a valid, passed, unexpired connection test can activate a revision.
- A delivery cannot exceed its revision's attempt limit in a retry cycle.
- A captured destination set is immutable for that receipt.
- Operator controls require authorization through the existing backend.

Before the next phase, review the per-destination table selection, immutable
configuration revisions, strict ordering, initial copy/capture handoff and
manual retry cycles. Authentication, adapters, River integration, executable
startup, admin forms and API destination models follow that review.
