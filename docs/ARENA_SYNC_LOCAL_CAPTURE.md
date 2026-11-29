# Local capture and ownership — Step 3 review

Status: implemented and tested behind disabled-by-default source infrastructure.
Active local databases have not been migrated or enabled for peer synchronization.
The existing direct database-delivery path remains available.

## Implementation map

| File | Responsibility |
| --- | --- |
| internal/domain/peersync/policy.go | Explicit field policy for all 17 scoring business entities. |
| internal/domain/peersync/authority.go | Current owner/epoch/version and tombstone checks, independent of transport. |
| internal/application/peersync/local_capture.go | Source seal -> service capture -> source acknowledgment, bounded per tick. |
| internal/infrastructure/postgres/peer_scoring/0002_local_capture.sql | Forward scoring-metadata migration, ownership guards and transactional facts. |
| internal/infrastructure/postgres/peer_local_source.go | Stable sealing, FK dependency order and source capture acknowledgment. |
| internal/infrastructure/postgres/peer_local_ledger.go | Immutable service group and route membership, replay deduplication. |
| internal/infrastructure/postgres/peer_local_test.go | PostgreSQL guard, scoped delta, tombstone and recovery tests. |

The source metadata installer now upgrades version 1 to version 2. Its original
version-1 SQL is unchanged. Service database migration 0003 remains unchanged.
No public entity/Prisma business model changed and no npm release is needed.

## Field ownership policy

| Entity / fields | Authority scope |
| --- | --- |
| events, athletes, contingent, participant, participant_team, draw | Planning. |
| category, age_group, weight_class, weight | Planning; a shared physical catalog row has one binding, not competing event owners. |
| match_schedule topology, weight/event, arena, pool, round, qualification, schedule number/type, date/session, creation metadata | Planning. |
| match_schedule status, winner, properties | Execution. |
| match_schedule red_corner, blue_corner, updated_at, updated_by | Explicit transaction intent selects planning or execution; current ownership still authorizes it. |
| match_schedule_calls, scores, final_score, winner | Execution, with assigned arena. |
| weight_verification and weight_verification_calls | Planning/verification desk in this first policy. No implicit arena owner is guessed. |

The last row resolves the earlier ambiguity conservatively: verification is an
event-desk responsibility until a separate assignment mechanism is reviewed.
The Go policy and embedded SQL field rules are checked against each other in tests.
Unknown columns fail closed when peer mode is enabled. A future business model
change must include a forward policy migration as well as its shared package change.

## Source registration and fencing

Peer mode requires explicit administrative provisioning before activation:

1. A stable local node ID matching LOG_SERVICE_SOURCE_ID and the service's local node.
2. Each record's event/arena binding, including newly allocated record IDs before creation.
3. Its planning/execution ownership rows and local grants at matching authority epochs.
4. A baseline/catch-up strategy for existing data before incoming peer delivery starts.

These are persistence primitives, not a working operator activation screen.
New-record authority allocation, guarded arena reassignment and the activation
workflow are required Step 9 work. Do not enable the guard on the current UI
and expect unprovisioned record creation to work.

The physical row trigger checks the installation's configured identity against
current ownership and its local grant epoch. It does not trust a browser-provided
node ID. Direct SQL without a matching grant fails too. Intent only selects a
policy scope; it cannot grant permission. Owner, epoch, arena or event changes
must use a coordinated authority-transfer procedure, not ordinary row editing.

Transfer rule: pause/fence the old owner, reconcile its accepted work, increment
the authority epoch, establish the new owner's matching grant and baseline,
then resume. Disconnected automatic transfer is unsupported. The transfer API
is deliberately deferred to authenticated management; editing one database's
ownership row alone is not a complete distributed transfer.

Ownership.Authorize checks expected/resulting record versions against the current
scope version for future incoming application. Local SQL assigns versions under
the source write lock. This does not introduce optimistic concurrency checks on
stale browser forms; ordinary edits by the current local owner remain serialized
operator actions. Incoming version checks are implemented in
[Step 5 application](ARENA_SYNC_APPLICATION.md).

Guard coverage is verified on runtime startup when optional metadata exists.
Missing/altered trigger/function definitions cause an error rather than silent
uncaptured writes. Install business tables before installing peer metadata; later
business-table additions need a reviewed guard/policy migration. The normal
database owner remains trusted: peer guards do not defend against a DBA disabling
triggers or modifying ownership metadata deliberately.

## Atomic delta capture

Every enabled business write takes the same statement-level source lock already
used by v2 writes and bootstrap. A row trigger computes actual changed fields,
checks their ownership and writes facts in the business transaction:

```text
business write + ownership version/tombstone + private source facts
                         + successful audit/outbox entry
                              -> one source commit
```

Facts are coalesced once per original transaction/entity/scope. Repeated writes
merge final field values and advance that scope's version once. Changes from
different events cannot silently split one transaction: the source transaction
rolls back. Unknown fields, unbound records and stale grants also roll back.

A deferred constraint checks that every mutated entity has a successful existing
source-outbox audit entry in that same PostgreSQL transaction. Raw unaudited DML
cannot commit while the guard is enabled. Failed/rolled-back operations produce
no committed peer facts. TRUNCATE is rejected because it cannot provide row deltas.

Deletes retain a tombstone and its version; ordinary recreation is rejected.
Mixed-ownership match_schedule deletion requires a dedicated handler and is
currently rejected in enabled mode. Overlapping field patches by two scopes on
the same record in one group are rejected rather than relying on ambiguous order.

Planning fields are absent from an execution patch. For example an execution
update to status/properties does not carry an old schedule_number or arena.
Properties is currently entirely execution-owned and replaces its JSON value;
it is not a general cross-owner nested JSON merge algorithm.

## Stable sealing and service capture

Transaction/group/change IDs are persisted in the source transaction. IDs use
128 random UUID bits encoded in the canonical ULID alphabet; they are identities,
not time cursors. Origin/event sequence allocation commits with the mutation.
Do not use the private fact_order identity as a cloud commit cursor.

NextLocal reads committed facts, checks policy, orders simple FK prerequisites,
computes the protocol digest and stores canonical sealed bytes. Patch/dependency
payloads are immutable after sealing. Repeated reads return the same IDs/digest.
Parent creates precede dependent changes; child deletes precede parent deletes.
Cyclic dependencies need explicit handlers and remain visible errors with facts
retained, not partially delivered or silently ignored.

LocalCapture then commits the group and complete eligible route membership in
the service database before marking the source journal captured. A crash between
these commits replays the same identity and digest without resampling routes.
Local groups enter application state applied because their effects already
committed at origin; the private source journal proves that original transaction.

A route must authorize the whole group, not a subset. Matching peer obligations
are queued but no peer network worker is installed until Step 6. Current route
and credential revocations are checked during capture; send-time checks follow
with the delivery worker. Source logs.processed acknowledgment waits for captured
peer obligations as well as the existing direct database-delivery obligations.
That flag remains separate from source journal captured and remote application.

The runtime drains optional peer capture before legacy ingestion while global
processing is enabled. With no optional metadata, it is inert. Pausing the worker
does not disable transactional guards or discard source facts. Disabling the
source guard is an administrative maintenance operation that requires a later
baseline; it is not the ordinary processing pause toggle.

## Backend integration

scoringTransaction accepts optional planning/execution intent and scopes it with
transaction-local set_config. Planning remains the default. Start and Finish use
execution intent so shared corner/updater fields belong to execution. Scope state
does not leak through the connection pool after commit/rollback.

```ts
// SaveExecution keeps the match effect and audit inside the existing source transaction.
return scoringTransaction(db, async trx => {
  // Perform the allowed business update and audit.success using trx.
}, "execution");
```

Storage permission/authority errors map to a safe WRITE_AUTHORITY_DENIED response.
The backend does not install peer metadata automatically. Ordinary operations
continue using the existing flow while distributed mode is disabled.

## Activation blockers carried into later steps

- The Step 3 cross-arena Finish blocker is resolved by
  [Step 5 deterministic corner projection](ARENA_SYNC_APPLICATION.md#cross-arena-winner-progression).
  Enabled metadata version 3 updates only the derived slot without claiming the
  target's execution ownership. Scores/status remain owned by the target arena.
  Delegated execution still requires stable topology and provisioned baselines.
- Step 9 must allocate bindings/grants for newly created records and coordinate
  arena changes with ownership. Operators must not manually maintain these tables
  for everyday scoring. Activation must also initialize existing record baselines.
- A shared catalog row cannot be independently owned through multiple event
  bindings. Cross-event catalog projection/routing needs an explicit supported
  policy before such deployments can enable writes.
- Transactions over 256 scoped changes are rejected by the guard. The 1 MiB
  protocol/JSON limits are checked at sealing; an oversized committed journal is
  retained and blocks capture visibly. Streaming/splitting cannot silently break
  transaction atomicity. High-volume draw/schedule workflows need compatibility
  verification before activation.
- Mixed schedule deletion, restoration and unsupported dependency cycles require
  explicit application handlers. Direct DB
  copy integrations must not target an enabled multi-writer peer as a substitute
  for the authenticated protocol.

These are explicit rollout constraints. Step 3 supplies the enforcement and
capture primitives; it does not make the full distributed application ready.

## Verification

Local PostgreSQL tests use unique temporary schemas and cover enabled guards,
unaudited direct SQL rollback, owner/epoch rejection, independent planning and
execution patches, coalesced versions, cross-event rollback, stable replay IDs,
parent/child ordering, tombstones, source acknowledgment waiting on peer delivery,
missing guard detection and disabled-mode compatibility. Unit tests check stale
versions/tombstone rejection without database dependencies.

Go race tests and vet passed. Backend build and all 14 v2 checks passed, covering
normal entity writes, audited transactions, Start/Finish, cookies and Swagger.
The backend checks verify disabled-mode compatibility; they do not claim all UI
flows are ready with distributed guards activated. No active database, published
package version or running process was changed by this step.
