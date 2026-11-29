# Arena and cloud synchronization design

Status: proposed implementation design; peer synchronization is not implemented.
Progress and review gates: [implementation checklist](ARENA_SYNC_PLAN.md).
Requirements: [arena topology](../../ARENA_DESIGN.md).

## Goal and topology

Every arena can operate locally. A centralized server collects and distributes
authorized changes over its LAN. Centralized servers that cannot reach each
other exchange changes through the cloud. Cloud outages delay inter-site
updates without preventing authorized local match operation.

```mermaid
flowchart TB
  A1[Arena 1] <--> C1[Centralized 1]
  A2[Arena 2] <--> C1
  A3[Arena 3] <--> C1
  A4[Arena 4] <--> C1
  C1 <-->|Outbound initiated upload and retrieval| Cloud[Cloud relay and scoring projection]
  C2[Arena 5 and Centralized 2] <-->|Outbound initiated upload and retrieval| Cloud
  Cloud --> Viewers[Cloud application]
```

The same Go executable supports arena, centralized and cloud capabilities.
An installation can combine arena and centralized capabilities with one node
identity and one delivery pipeline. No Redis or additional message broker is
required. PostgreSQL stores durable state; River schedules bounded background work.

## Existing implementation boundary

The current service captures successful audited local transactions, freezes row
changes and prerequisites, and delivers them to selected PostgreSQL destinations.
It already has immutable destination revisions, encrypted credentials, attempt
history, transaction grouping, target receipts, management controls and bootstrap.

It does not receive peer changes, forward received changes, enforce cross-node
ownership, provide cloud subscriptions or notify scoring UI caches.
Current whole-row upserts and selected-table replacement must not be used as a
multi-writer merge strategy. Existing database-copy integrations remain a
separate destination kind with their documented behavior.

## Responsibilities and boundaries

| Component | Responsibility |
| --- | --- |
| Local capture | Convert successful local audited transactions into immutable change groups. |
| Peer receiver | Authenticate, authorize and durably accept incoming groups. |
| Apply use case | Check schema, ownership, versions and prerequisites; apply groups atomically. |
| Router | Freeze authorized delivery obligations for each accepted group. |
| Peer delivery | Upload groups and reconcile acknowledgments without changing their identity. |
| Cloud feed | Retain subscribed groups and durable per-subscriber progress. |
| Snapshot/catch-up | Establish a scoped baseline and replay subsequent groups without a gap. |
| Management | Configure peers and inspect connectivity, application, delivery and conflicts. |
| UI notifications | Inform the local backend after committed changes so affected caches refresh. |

Domain packages contain plain models and invariants. Application use cases own
narrow ports for the operations they need. PostgreSQL, River, HTTP, secrets and
notification adapters implement those ports. Presentation validates transport
DTOs and maps safe errors; command composition wires dependencies.

New synchronization use cases should have focused files by responsibility.
Do not add peer logic to the existing large database-delivery adapter. Add a
comment before each named function explaining its purpose and important boundary.

## Identity and protocol

One stable node ID identifies one installation; process restarts do not create
new node identities. A group's origin node and original transaction ID survive
every hop. Each change has an immutable origin-scoped ID. The immediate sender
is transport metadata, not the origin.

The versioned envelope includes group identity, origin identity, event scope,
ordered changes, entity references, operation, payload version, authority epoch
and expected/resulting versions for the affected ownership scope. Timestamps
are diagnostic metadata, not cross-node conflict ordering.

Deduplication checks both identity and canonical content integrity. Receiving
the same identity with different content is a protocol conflict. Validate the
entire group before acceptance; authorization or size errors must not silently
accept only part of a transaction. Unsupported versions require visible attention.

Received changes must not be recaptured as newly originated audit events.
Keep provenance on application receipts and distinguish replication application
from local business writes while retaining appropriate audit history.

## Persistence and acknowledgment

There is no distributed transaction between the service and scoring databases.
Use a recoverable sequence:

1. Commit the inbox group and immutable routing obligations in the service database.
2. Acknowledge durable receipt to the sender; do not claim business application.
3. Apply the whole group and its application receipt in one scoring transaction.
4. Record completion and release eligible forwarding jobs in the service database.
5. Reconcile incomplete transitions after restart using the scoring receipt.

Forwarding obligations are durable at acceptance, but blocked until local
application succeeds. A relay that cannot apply a group reports a blocked group
rather than pretending it has synchronized. A future relay-only mode would need
an explicit, separately reviewed contract.

Source `logs.processed` continues to describe completion of the source's captured
delivery obligations. A peer obligation completes on durable remote acceptance.
Remote application progress is tracked separately; processed never means every
node has applied the change. Existing direct database obligations continue to
require committed target effects and receipts.

## Ownership and conflict policy

Proposed default: one planning authority per event owns event configuration,
participants, draws and schedule planning. The assigned arena owns match
execution, calls, scores and results. Review the exact entity/field matrix before
implementing application handlers.

Planning and execution fields need independent versions even when they occupy
one physical table. Apply allowed field patches rather than stale whole-row
snapshots. Row deletion and changes that affect both scopes need explicit rules.

Authority transfer increments a fencing epoch. Previous owners cannot overwrite
the new owner's work. Offline nodes may continue only within their valid scope;
unsafe ownership transfers and shared planning decisions wait for coordination.
Never resolve conflicts using arrival order or device timestamps.

Cloud operator edits are commands sent to the responsible authority. Accepted
arena-originated changes are events the cloud can relay. Full cloud editing is
outside the first implementation; cloud viewing is included.

Deletes require versioned tombstones. Missing predecessor versions wait for
dependency recovery. Conflicts block the affected ordered stream and are visible
to operators; unrelated destinations and independent streams can continue.

## Routing, ordering and cloud catch-up

Routes are scoped by authorized event, arena and data needs, not just table name.
Persist the route revision assigned to each group. Configuration changes affect
new work unless an explicit backfill is requested. Scope removal must revoke
future access, including pending delivery and feed retrieval; do not continue
sending data merely because an old route captured it.

Preserve origin transaction atomicity and origin-stream ordering. There is no
global transaction across nodes. Dependencies across origins must be explicit;
a feed position does not grant business authority or replace version validation.

Cloud acceptance creates authorized feed entries durably. Feed positions become
visible in commit-safe order so a subscriber cannot advance past a transaction
that commits later. Both centralized servers upload and retrieve changes through
outbound connections. Use bounded batches and long polling initially.

Track durable reception and application progress separately. Subscriber reception
cursors advance only after complete groups are stored locally. Failed local
application remains visible and recoverable even after the reception cursor moves.
Filtering must not accidentally skip newly authorized history; scope changes
require an explicit baseline/backfill or a new subscription generation.

Example: C1 uploads arena change X, cloud retains X, offline C2 later retrieves
X from its saved cursor, applies X and forwards X locally with its original ID.
Deduplication prevents cloud/LAN loops even when multiple paths exist.

## Safe bootstrap and retention

Peer bootstrap merges only the requested authorized ownership partition. It
must not replace an entire centralized table or delete another arena's records.
Coordinate the snapshot's consistent watermark with retained changes and replay
before declaring ready. Include scoped tombstones, schema version, ownership
epochs and integrity metadata.

Feed and tombstone retention must have a documented policy. Never silently skip
expired history. Return an explicit snapshot-required state when a cursor is no
longer recoverable. A snapshot/replay acknowledgment is required before pruning
history that remains necessary for a supported subscriber.

## Failures, controls and security

Keep three actual processing attempts as the default. Add connection availability
checks with bounded exponential backoff and jitter; known-offline waiting does
not consume per-group attempts. Interrupted or failed actual executions retain
their attempt history. Permanent schema, permission or protocol failures require
attention. Recovery, pause, disable and reconnect must preserve accepted work.

Keep the existing management listener private. Peer traffic uses a separate
authenticated interface and per-node credentials, scoped authorization, credential
rotation/revocation, bounded payloads and rate/concurrency limits. Public cloud
transport uses TLS. LAN transport security is configurable for the deployment;
plain HTTP exposes payloads and bearer credentials to the local network and
must not be treated as equivalent to encrypted transport.

Do not replicate login sessions, passwords, management secrets or worker tables.
Prefer allowlisted business payloads. Log safe metadata and correlation IDs,
not captured row contents or credentials.

Bound queues, connections, batch bytes and snapshot memory for the target of
at least 3 GB RAM shared with UI and other services. Measure resource use during
the multi-node acceptance tests before choosing higher concurrency.

## Deployment and acceptance

Ansible supplies node roles/identity, connections and secrets through protected
environment files; systemd supervises the binary. Service migrations install
automatically through the existing versioned initializer. Never rewrite applied
migrations. Scoring model changes go through scoring-entities first, then publish,
update FE/BE dependencies and apply scoring-owned migrations.

The rollout is additive and disabled by default. Existing database delivery must
continue working. A deployed binary must understand installed migrations before
it can be a rollback target; take backups and define forward repair procedures.

Acceptance requires A1 -> C1 -> A2, A1 -> C1 -> cloud -> C2, reverse authorized
planning updates, offline catch-up, duplicate paths, transaction rollback, crash
recovery at every persistence boundary, stale-owner rejection, safe scoped
bootstrap, expired-cursor recovery and bounded resource use. See the checklist
for incremental review and verification gates.
