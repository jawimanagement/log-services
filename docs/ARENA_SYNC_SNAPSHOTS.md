# Scoped baseline recovery and retention — Step 8

Status: implemented for review. Step 7 was accepted by the request to continue.
Recovery transfers complete authorized events. It merges ownership partitions;
it never clears an event or replaces another owner's records indiscriminately.
The current databases, environment files and running processes are unchanged.

## Structure and maintenance rules

| Layer / file | Responsibility |
| --- | --- |
| domain/peersync/snapshot.go | Manifest, page, receipt, ownership, integrity and size invariants. |
| application/peersync/bootstrap.go | One request/download/install/confirm stage with narrow ports. |
| application/peersync/snapshot.go | Authenticated snapshot provider port. |
| infrastructure/postgres/baseline_provider.go | Queue, live access, source/feed cut, staged export publication. |
| infrastructure/postgres/baseline_export.go | Repeatable-read source copy and bounded page writer. |
| infrastructure/postgres/baseline_schema.go | Business contract fingerprint and actual FK prerequisites. |
| infrastructure/postgres/baseline_install.go | Atomic scoring merge, original receipt proofs and vectors. |
| infrastructure/postgres/baseline_units.go | Owner fences, field partition merge and FK ordering. |
| infrastructure/postgres/baseline_ledger.go | Restart-safe download checkpoints and completion reconciliation. |
| infrastructure/postgres/baseline_remote.go | Protected live peer settings for each network operation. |
| infrastructure/postgres/baseline_retention.go | Conservative bounded feed/payload pruning. |
| infrastructure/postgres/baseline_runtime.go | Dedicated pool, stage deadline, readiness and shutdown. |
| infrastructure/postgres/baseline_progress.go | Safe management progress without business data. |
| infrastructure/peerwire/snapshot.go | Strict case-sensitive JSON envelopes and duplicate rejection. |
| infrastructure/peerclient/snapshot.go | Bounded HTTP requests and response verification. |
| presentation/peerhttp/snapshot.go | Exact routes, methods, body admission and error mapping. |

Domain/application code does not import pgx, River or HTTP. Repositories expose
only operations needed by this use case. Keep comments above named functions.
Do not add operator confirmation, credential management or authority transfer to
the download worker; those belong to Step 9 management use cases.

```go
// RecoverOnce advances one durable stage; repeated calls resume checkpoints.
func RecoverOnce(ctx context.Context, ledger peersync.BaselineLedger,
    remote peersync.BaselineRemote, scoring peersync.BaselineScoring) error {
    return (peersync.Bootstrapper{
        Ledger: ledger, Remote: remote, Scoring: scoring, Worker: "recovery",
    }).Once(ctx)
}
```

## Consistent source/feed boundary

1. Acquire the scoring write lock on the source connection, outside a transaction.
2. Start a repeatable-read, read-only transaction and establish its MVCC view.
3. Under the service publication/subscription locks, capture the last committed
   subscription position and durably pin replay after that position.
4. Release the source write lock. Concurrent scoring writes can now continue;
   bulk copying reads only the established MVCC view.
5. Stage pages, verify all hashes/totals and publish the complete manifest atomically.

The service lock is released before copying bulk data. An incomplete export is
never readable. A lost export transaction must rebuild from a new MVCC view;
its unpublished partial pages are discarded under the next fenced claim.

The source may contain applied groups not yet published to the cloud feed.
Therefore the snapshot carries **exact original receipt identities/digests** and
complete per-origin event vectors in addition to its feed cut. On replay, those
groups return their imported scoring receipts instead of repeating effects.
A vector without matching receipt proofs is rejected. Unsealed committed local
journals wait for the existing capture worker without spending failure attempts.

## Merge and ownership rules

- Existing local ownership partitions, versions, journals and unrelated events
  remain intact. Shared schedule intent fields stay local on mixed-owner rows.
- Foreign updates require the same existing owner and authority epoch. A target
  ahead of the snapshot, a different owner/epoch or an attempted resurrection
  fails the entire installation. No last-arrival ownership transfer is allowed.
- A new observer can restore foreign-owned rows and prerequisites. Missing state
  owned by the recovering node requires a reviewed local-authority recovery flow;
  it cannot silently resume its old writer identity from someone else's snapshot.
- Missing rows are not interpreted as deletion. Explicit versioned tombstones
  delete only their authorized foreign-owned rows. Mixed-owner deletion fails
  rather than deleting a local owner's fields. Tombstones remain afterward.
- Users, roles and credentials are never transferred. Referenced identities must
  already exist. Unbound business prerequisites, unsupported columns, incompatible
  contracts, composite/cross-schema FKs and cyclic creation graphs fail closed.
- Actual FK ordering and final event/arena/team validation apply. Nullable unique
  schedule numbers are staged for atomic permutations. Derived winner-to-corner
  projections use the existing handler without claiming target execution ownership.
- Exact snapshot permits admit only reviewed fields under the final owner fences.
  Effects, audit records, proof receipts, vectors and the installation receipt
  commit in one scoring transaction. Received state never becomes a new origin.

The final merge uses the normal global scoring write lock. Conflicting incoming
application claims for the affected events pause during baseline recovery; already
running claims drain first. Ordinary local writes continue during download and
are serialized only for the bounded final scoring transaction.

## Restart and acknowledgment protocol

```text
requesting → waiting → downloading → applying → acknowledging → complete
                         ↑ durable page checkpoint
                                      ↑ atomic scoring receipt
```

Each page has a SHA-256 content hash, index and previous-page hash. The manifest
binds its recipient, source, subscription generation, scopes, schema fingerprint,
ordered page hashes and totals. Hashes use the Go JSON profile, retaining JSON
number spellings; they provide integrity within the authenticated peer trust model,
not end-to-end signatures against a malicious authorized cloud.

Downloaded pages and their checkpoint commit together. After the scoring commit,
a matching source receipt recovers service completion without repeating writes.
Accepted inbox records covered by **exact** proof digests become applied and
release their existing forwarding obligations. The cloud must confirm the same
manifest receipt before local received/applied/acknowledged cursors advance to
the cut and ordinary post-cut retrieval resumes. A lost confirm response is safe
to retry. Incompatible authorization/configuration changes require review.

Failures preserve checkpoints. Offline/backpressure waits do not spend the default
three attempts; protocol failures and interrupted leases do. Permanent authority,
schema or integrity failures become `needs_attention`. A failed baseline continues
to block its event's incoming applications until reviewed recovery.

## Peer API and limits

See [OpenAPI](PEER_API.openapi.json). All routes use peer credentials and current
subscription/grant authorization; the private management token grants no access.

| Route | Purpose |
| --- | --- |
| POST /v1/sync/snapshot | Idempotent `{request_id,cursor}`; 202 queued/ready status. |
| GET /v1/sync/snapshot/:id | Build state and optional complete manifest. |
| GET /v1/sync/snapshot/:id/page/:index | One immutable page. |
| POST /v1/sync/snapshot/confirm | `{snapshot_id,digest,cursor}` after scoring commit. |

Every artifact read and confirmation rechecks current peer, credential expiration/
revocation, immutable generation scopes and all delegated original node IDs.
No business page is exposed before publication or after expiry. Global processing
pause stops snapshot operations as well. Outbound connections use the existing
TLS and explicit loopback-development policy, reject redirects and bound bodies.

| Resource | Bound |
| --- | --- |
| Request / receipt JSON | 4 KiB |
| Manifest / status JSON | 64 KiB |
| Page | 1 MiB and at most 256 items |
| Snapshot | 64 MiB, 128 pages, 100,000 items |
| Ready artifact lifetime | One day from request creation |
| Unexpired jobs per subscription generation | Four |
| Worker stage / lease | 90 seconds / 120 seconds |
| Runtime source pool | Two connections, separate from ordinary delivery |
| Management progress | Latest 100 sanitized checkpoints |

Export copies one page at a time. Final installation loads a bounded snapshot
into memory; decoded JSON uses more memory than its wire bytes. These limits
are protective ceilings, **not proof of a 3 GB deployment budget**. Very large
events/history fail visibly instead of using an unbounded fallback. Step 12 must
measure memory and merge-lock duration on the intended small machine.

## Retention and offline support

Retention is disabled in `log_service_peer_retention` by default, independently
of snapshot enablement. Defaults: minimum age 30 days, batch 500 (maximum 5,000),
one pass per minute. The same publication lock serializes pruning and feed cuts.

- Supported subscribers retain all unacknowledged feed history, including while
  disabled or offline. `support_until=NULL` means no automatic offline expiry.
- Normal pruning requires a contiguous old prefix behind an **applied** receipt.
- Explicit support expiry can prune beyond that receipt only with a ready,
  unexpired, same-generation/scope recovery artifact. It sets `snapshot_required`.
- Active snapshot cuts pin all replay after their boundary. Building artifacts
  without a cut conservatively pin the whole stream. Stale readers receive
  `snapshot_required`; positions are never silently skipped.
- Canonical service group payloads retire only after local application, cloud
  publication, all feed references and all forwarding/status obligations finish.
  Identity, sequence and digest ledgers remain for duplicate/conflict detection.
- Source receipts, ownership tombstones, local journals/facts and ordinary audit/
  database-copy outbox retention are not deleted by this worker. Expired export
  page bytes are eligible for bounded cleanup during enabled retention passes;
  diagnostic manifests remain. With retention disabled, expired artifact bytes
  also remain stored: Step 9 must make disk/cleanup policy visible before activation.

```sql
-- Inspect support/recovery needs before a later confirmed management change.
SELECT id, generation, retained_from, support_until
FROM log_service_peer_subscriptions;
SELECT enabled, minimum_age_days, batch_size, last_pruned_count
FROM log_service_peer_retention WHERE singleton;
```

Do not expire support, delete history or change generations to bypass a conflict.
Bootstrap from a reviewed source or restore the relevant durable metadata backup.

## Installation, observability and remaining work

Service migration 0008 is forward-only and installed by normal startup. Source
metadata v4 is private infrastructure, installed under the existing source installer
lock. Existing routine/checksum verification accepts older supported metadata and
upgrades transactionally. Missing durable synchronization tables refuse empty
repair; compatible missing indexes can be repaired. Older binaries reject the
new schema, so rollback requires the previous database backup or a compatible fix.
No scoring business models changed; no npm publish or FE/BE dependency bump is needed.

`LOG_SERVICE_PEER_SNAPSHOT_ENABLED=false` is the default. Enabling it requires
APPLY plus CLOUD or PULL, matching source/service identities and the source runtime
configuration. It does not open a centralized node's inbound listener. Main starts
the bounded recovery runtime after database setup, admits work under fixed startup
settings, cancels/joins workers, then closes their client/source/service resources.
Readiness reports local storage/identity failures; remote waits live in durable
per-job state. `snapshot_storage_unavailable` logs contain safe categories only.

`GET /v1/status` and the existing v2 status proxy/Swagger now preserve optional safe
`snapshots` checkpoints. FE read contracts accept them while older responses still
work. Page content, manifests, scopes and protected configuration stay private.

Step 9 still owns operator activation/retry/refresh UI, proof-backed provisioning,
authority recovery, shared catalog ownership and reviewed support/retention controls.
Prisma preservation of private source objects belongs to Step 11. Original receipt/
tombstone growth and small-machine resource measurements remain Step 12 concerns.

## Verification

Tests use disposable PostgreSQL schemas and local HTTP listeners. Coverage includes
mixed-owner preservation, source-commit/service-crash recovery, original replay,
altered pages, revoked credentials, concurrent writes during export, fresh observer
FK creation, retained tombstones, interrupted exports, expired cursors, conservative
retention, payload replay after retirement and schema upgrade/repair. Domain/wire
tests cover scope, hashes and ambiguous JSON. Backend status tests verify that safe
progress survives while manifests and protected fields are stripped.

Run the opt-in local Go integration suite with `LOG_SERVICE_TEST_ENV_FILE` pointed
at a local test configuration, plus `go vet ./...`, BE `test:v2`/build/typecheck and
FE typecheck. Record final results in [the implementation checklist](ARENA_SYNC_PLAN.md).

Verified 2026-11-27: full Go race/integration suite, Go vet, all 17 backend v2 tests,
backend build/typecheck, frontend typecheck and OpenAPI/reference checks passed.
All integration effects were confined to disposable schemas/listeners.
