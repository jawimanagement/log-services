# Arena synchronization storage — Step 2 review

Status at Step 2: schema and installers implemented; verified using isolated local PostgreSQL
schemas. Active local databases have not been upgraded by this step. No peer
receiver, delivery adapter or cloud feed runtime is wired yet.

## Service migration 0003

`internal/infrastructure/postgres/migrations/0003_peer_sync.sql` is additive.
Previously installed migrations 0001 and 0002 are unchanged. The service now
owns 22 managed tables: 11 existing tables and the following 11 new tables.
The schema history and River tables are tracked separately as before.

| Table | Responsibility and important keys |
| --- | --- |
| log_service_peer_nodes | Stable identities/capabilities; at most one local node. |
| log_service_peers | Direct connection endpoint, disabled default, revocation. |
| log_service_peer_credentials | Encrypted immutable credential revisions tied to a peer. |
| log_service_peer_routes | Scope/config revisions, credential reference, three-attempt default; one enabled revision per peer. |
| log_service_peer_groups | Original transaction content; primary key origin/group, unique origin/event/sequence and origin/event/transaction. |
| log_service_peer_applications | Mutable local application progress and claim/lease, separate from immutable group content. |
| log_service_peer_forwarding | One obligation per origin/group/peer, frozen route revision, retry cycle and durable acceptance timestamp. |
| log_service_peer_attempts | Attempt history; at most one running attempt per obligation. |
| log_service_peer_subscriptions | Immutable scope generations; disabled default, retained boundary and next feed position. |
| log_service_peer_feed | Ordered whole-group references within a subscription generation. |
| log_service_peer_progress | Durable received/applied positions and explicit snapshot-required flag. |

Origins do not reference the direct peer table: an arena's original group can
arrive through a centralized server without the receiving node having a direct
connection to that arena. The immediate sender references a known node.

Groups retain canonical bytes in `bytea`, not just JSONB. JSONB can normalize
numeric spelling, which would violate the reviewed protocol's integrity profile.
The digest is stored separately and tied to the original group identity.
Future acceptance adapters must validate content/digest before storing it and
must never rewrite immutable group or revision content.

Cross-table foreign keys bind a route to its peer and credential revision. Group
references protect accepted content from accidental deletion while obligations
or feed entries exist. SQL checks reject malformed digests, unsupported protocol
versions, invalid counters/states, application without completion time, and
applied progress beyond received progress. Work indexes cover pending
application, per-peer forwarding and running attempts.

Scopes are stored as nonempty JSON arrays. Full scope validation, capability
deduplication, field permissions, current authorization, state transitions,
immutable revision enforcement and cross-record attempt budgets remain
application/adaptor responsibilities, not guarantees of arbitrary direct SQL.
Those handlers are introduced in later reviewed steps.

Feed positions must be allocated by locking/updating the subscription row and
inserting its feed entries in the same transaction. A PostgreSQL sequence or
identity is not a safe commit cursor. Migration 0003 provides storage only;
the actual commit-safe allocator and catch-up implementation belong to Step 7.
No retention job currently deletes peer history.

## Service startup compatibility and repair

The initializer validates the required tables for each migration version.
A fresh installation records the correct intermediate snapshots; upgrading an
existing version-2 database installs only migration 0003 and preserves existing
operator controls and source/delivery state.

Missing peer tables cause a recovery error before automatic repair. An empty
replacement could discard already acknowledged changes, credentials or cursors.
Restore durable state from backup; do not report an empty table as recovered.
Compatible missing indexes/constraints can be restored transactionally while
preserving rows. Unrecognized drift rolls back repair.

An old executable rejects version-3 migration history on restart. Deploy a
schema-compatible binary; do not assume replacing the executable with an older
one is a valid rollback. These additions do not modify existing delivery queries.

## Infrastructure metadata inside scoring databases

`peer_scoring/0001_receipts.sql` installs three service-owned tables alongside
scoring data. `PreparePeerScoring` is an explicit, reusable installer; it is not
called by `serve` in this step.

| Table | Purpose |
| --- | --- |
| log_service_peer_apply_receipts | Origin/group/digest plus event/sequence, committed with business effects. |
| log_service_peer_ownership | Entity/scope owner, epoch, version and persistent deletion tombstone. |
| log_service_peer_streams | Applied origin/event sequence, updated with effects and receipts. |

`log_service_peer_schema` keeps this installer's version, embedded-SQL checksum
and catalog snapshot. Installation uses a dedicated caller-owned connection,
transaction-scoped advisory lock and transaction-local search_path. It requires
an existing schema; it does not create or migrate business tables.

Repeated installation verifies checksums and catalog state. Missing receipts,
ownership or streams, altered definitions and unknown preexisting tables fail
safely. The transaction also rolls back a newly created history table when the
installation is rejected. There is no destructive automatic recovery.

These are service infrastructure, analogous to the existing destination receipt
table. No public scoring entity, Prisma business model, FE/BE dependency or
business-schema migration changed. Therefore no scoring-entities publication is
needed for this step. Future changes to business models still require the shared
package release and backend migration sequence.

The receiving adapter must apply effects, ownership/version changes, stream
progress and receipt in one scoring transaction. Matching receipt replay skips
effects; mismatched digest is a conflict. That orchestration is Step 5, not an
implemented endpoint here. Audit provenance/echo suppression is also still pending.

```go
// InstallPeerMetadata prepares service infrastructure before enabling a future peer applier.
func InstallPeerMetadata(ctx context.Context, conn *pgx.Conn, schema string) error {
    return postgres.PreparePeerScoring(ctx, conn, schema)
}
```

Use a trusted configured connection/schema; never accept them directly from an
unauthenticated request. The future startup composition must run this installer
before enabling a peer application worker. No scoring changes are installed by
the current CLI's service-only migrate command.

## Verification evidence

Executed on 2026-11-24 against local PostgreSQL using unique temporary schemas
that are removed by test cleanup:

```sh
LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test -race ./... -count=1
go vet ./...
```

Passed checks include:

- Fresh installation, repeat startup and concurrent service installation.
- Upgrade from version 2 with controls and source identity preserved.
- Failure during migration 0003 leaves version 2 and no partial peer tables;
  retry with the correct migration succeeds.
- Schema/checksum drift rejection and missing peer data refusing empty repair.
- Index repair preserving inbox contents.
- Identity collisions, orphan route/group references, invalid application states,
  invalid progress and revoked-but-enabled peers rejected by PostgreSQL.
- Repeated scoring metadata installation, checksum rejection, unknown metadata
  rejection and missing scoring receipts blocking reinstallation.
- A deliberately failed scoring transaction rolls back its business effect and
  receipt together.
- Existing integration configuration, management, migrations and attempt-budget
  tests continue passing.

These verify persistence primitives, not successful multi-node synchronization.
Only temporary schemas were changed. The running binary, active service database,
scoring_local, scoring_local_sync and published package versions were left intact.

## Deployment and recovery procedure

1. Back up the service database and scoring data, including infrastructure tables.
   Preserve encryption keys and stable node/source identities separately and securely.
2. Drain/stop the supervised service before an actual upgrade; retain a compatible
   binary and verify the backup can be restored. No deployment was performed here.
3. Deploy the new binary; its normal `migrate`/`serve` path installs service migration
   0003 under the existing startup migration lock. Run `check` afterwards.
4. Keep peers disabled. Install scoring metadata explicitly only when the reviewed
   peer startup/applier is introduced. Do not run schema SQL by hand as a substitute
   for its checksum/version installer.
5. If installation fails, inspect the sanitized error and fix configuration or
   apply a reviewed forward repair. Failed SQL is transactional and has no history entry.
6. If durable peer/scoring metadata is missing, stop processing and restore a
   coherent backup. Reconcile target receipts and source state before resuming;
   never delete history/receipts to make startup pass.

After durable acceptance has been used, rolling back only one database can lose
acknowledged work. Recovery must consider service inbox, scoring effects/receipts
and peer subscription positions together. Production restore/rejoin and scoped
snapshot runbooks will be completed before activation in Steps 8 and 11.

## Step 3 extension

The installer now supports a forward metadata version 2 for source guards/facts.
Version 1 remains unchanged. Guard function/trigger definitions and enable states
are now included in scoring metadata verification. See the
[local capture review](ARENA_SYNC_LOCAL_CAPTURE.md) for current schema and runtime
behavior; the original Step 2 evidence above remains historical.
