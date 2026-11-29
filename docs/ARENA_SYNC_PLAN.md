# Arena synchronization implementation checklist

Status: Steps 0–8 accepted with complete-event sharing; Step 9 checkpoints 9.1/9.2 accepted,
checkpoints 9.3 (authority/provisioning), 9.4 (confirmed activation) and 9.5 (arena delegation)
implemented after the user's request to finish the log-service integration (2026-11-29). Steps 10–12 follow.
Arena-filtered proofs remain deferred.
Design: [arena and cloud synchronization](ARENA_SYNC_DESIGN.md).

## Tracking and review rules

- `[x]` means the described deliverable exists; it does not imply user approval.
- `[ ]` means pending. Record partial work in remarks without checking the item.
- Implement one numbered step, verify it, update this file, and present its files,
  behavior, evidence and remaining concerns for review before starting the next.
- Keep unrelated changes and existing local data intact. Do not reset databases,
  publish packages or deploy while preparing models/documentation.
- Add forward migrations only. Shared scoring model changes require the package
  release and dependency/migration sequence in the design document.
- Preserve the existing direct PostgreSQL delivery flow throughout the rollout.

## Existing foundation — implemented before this plan

- [x] Independent Go executable, service database and automatic migrations.
- [x] Local success-audit capture and frozen transaction groups.
- [x] PostgreSQL destinations with tested immutable configurations and encrypted secrets.
- [x] Destination receipts, bounded workers, durable attempts and manual retries.
- [x] Database-copy initialization, global controls and management UI.

These checks describe the existing implementation, not new multi-node support.
Previous verification is documented in [DELIVERY.md](DELIVERY.md).

## Step 0 — design and tracking

- [x] Document topology, responsibilities and current implementation gaps.
- [x] Document identity, acknowledgments, ownership, catch-up and bootstrap rules.
- [x] Create ordered implementation and acceptance checklists.
- [x] Link the design and checklist from the service README.
- [x] User review of design and implementation sequence (accepted 2026-11-24).

Remarks: documentation only; no runtime, schema, package or local database changes.

## Step 1 — domain models and protocol contracts

- [x] Define node identity and combinable arena/centralized/cloud capabilities.
- [x] Define peer identity, credential reference, scoped routes and immutable revisions.
- [x] Define versioned change groups, original identities and canonical content integrity.
- [x] Define ownership scope, authority epoch, record versions and tombstones.
- [x] Define inbox/application/forwarding states, receipts, subscriptions and cursors.
- [x] Define accepted/applied/delivered/conflict acknowledgment semantics.
- [x] Specify required narrow application ports without PostgreSQL/HTTP dependencies.
- [x] Add invariant tests and representative protocol examples; update model documentation.
- [x] Present models/contracts for user review before migrations or runtime wiring.

Review focus: naming, ownership matrix proposal, transitions, backward compatibility.
No migrations, releases or network listeners in this step.

Review artifact: [model contracts and examples](ARENA_SYNC_MODELS.md).

- [x] User acceptance of Step 1 before starting Step 2 (accepted 2026-11-24).

Verification (2026-11-24): Go race-enabled test suite and go vet passed;
database-dependent cases without the opt-in integration environment are skipped.
No runtime wiring, dependency changes, migrations or database writes were added.

## Step 2 — durable persistence and upgrades

- [x] Map reviewed models to service tables, constraints and indexes.
- [x] Design scoring application receipts and replication provenance with no audit echo.
- [x] Add versioned service migrations and verified schema repair expectations.
- [x] If scoring-owned models change: update scoring-entities, publish through commit.sh,
      update FE/BE package versions and apply the forward scoring migration.
- [x] Prove fresh installation, upgrade from migration 0002, repeat startup and rollback
      on migration failure using isolated test schemas.
- [x] Document backup, binary compatibility and recovery requirements; request step review.

Review artifact: [storage, upgrades and recovery](ARENA_SYNC_STORAGE.md).

Shared business model changes were unnecessary: scoring metadata is service-owned
infrastructure with its own explicit installer. No package release was performed.
All Go tests passed with the local PostgreSQL integration environment enabled,
including upgrade and failure rollback. go vet passed. Tests used isolated schemas;
active databases and the running binary remain unchanged.

- [x] User acceptance of Step 2 before starting Step 3 (accepted 2026-11-24).

## Step 3 — local change conversion and ownership enforcement

- [x] Review and finalize the entity/field ownership matrix and authority-transfer rules.
- [x] Adapt local capture into immutable protocol groups with stable replay identities.
- [x] Capture field patches, versions, dependencies and tombstones transactionally.
- [x] Enforce local authority/epoch at scoring write boundaries so invalid writes cannot
      bypass ownership by avoiding the synchronization receiver.
- [x] Preserve planning fields when arena execution changes and reject stale versions.
- [x] Verify normal local writes, concurrent scopes, grouped operations and stale owners;
      request step review.

Review artifact: [local capture, policy and activation limits](ARENA_SYNC_LOCAL_CAPTURE.md).

Version 2 of the service-owned scoring metadata adds disabled source guards and
transactional facts. The runtime captures optional installed facts before legacy
ingestion; active databases were not migrated. No shared business model/package
release was needed. Backend Start/Finish declare execution intent.

- [x] User acceptance of Step 3 before starting Step 4 (accepted 2026-11-24).

## Step 4 — peer receiver and authentication

- [x] Add a separate peer interface; retain the private management listener.
- [x] Add per-node authentication, scope authorization and rotation/revocation handling.
- [x] Validate full groups, supported versions, identities, integrity and bounded payloads.
- [x] Persist inbox groups and immutable blocked forwarding obligations before receipt ACK.
- [x] Deduplicate matching retransmissions and reject identity/content collisions.
- [x] Verify unauthorized peers, mixed-scope groups, invalid payloads, duplicates and
      acceptance crash recovery; request step review.

Review artifact: [peer receiver and protocol boundary](ARENA_SYNC_RECEIVER.md).

Service migration 0004 separates incoming hashed credentials and grants from
outbound secrets. The receiver is disabled by default and accepts durable inbox
state only; scoring application/network forwarding are subsequent steps.
Full Go race tests (including local PostgreSQL and HTTP/TLS), vet, formatting
and OpenAPI field-alignment checks passed on 2026-11-24. No active database or
environment was changed and no npm release was needed.

- [x] User acceptance of Step 4 before starting Step 5 (accepted 2026-11-24).

## Step 5 — atomic incoming application and reconciliation

- [x] Apply allowlisted changes, prerequisites and application receipts in one scoring TX.
- [x] Resolve creator/updater foreign-key identities through the reviewed baseline or
      explicit mapping; never auto-create privileged accounts from peer payloads.
- [x] Define and implement authorized winner propagation when the next match belongs to
      another arena; retain atomic finish behavior or a clearly reviewed command workflow.
- [x] Prevent newly originated capture of received events while preserving audit provenance.
- [x] Record application completion and release forwarding work recoverably.
- [x] Handle predecessor gaps, tombstones, authority conflicts and safe error reporting.
- [x] Reconcile crashes before/after each database commit without repeated side effects.
- [x] Verify transaction rollback and existing schedule constraints; request step review.

Review artifact: [incoming application, recovery and activation limits](ARENA_SYNC_APPLICATION.md).

Service migration 0005 adds durable application attempts; scoring metadata version 3
adds exact write permits, audit provenance and deterministic next-corner projection.
Finish uses projection only when that metadata is enabled; ordinary mode retains
its existing behavior. Application is opt-in and currently requires complete
event-wide streams, matching node identities and provisioned authority/baselines.
No public model changed; no npm release is required. Tests use disposable schemas;
active databases, environments and processes remain unchanged.

Verification (2026-11-24): full Go race tests against temporary PostgreSQL schemas,
vet, backend build/typecheck and all 15 v2 tests passed, including actual Finish
projection and rollback. Documentation links and formatting checks passed.

- [x] User acceptance of Step 5 before starting Step 6 (accepted 2026-11-24).

## Step 6 — LAN forwarding and connectivity recovery

- [x] Add peer delivery adapter and preserve original identities across all hops.
- [x] Route authorized groups to other recipients while suppressing duplicate work.
- [x] Add connection backoff separately from the default three actual processing attempts.
- [x] Preserve known per-origin order and independent destination progress with bounded queues.
- [ ] Define and verify authorized ordering/skip proofs for arena-filtered streams;
      keep application event-wide until legitimate sequence omissions are distinguishable.
- [x] Treat receiver busy/paused backpressure as waiting rather than exhausting record attempts.
- [x] Expose remote accepted/application progress separately from source logs.processed.
- [x] Verify A1 -> C1 -> A2, reverse planning updates, loops, offline reconnect and
      pause/disable behavior; request step review.

Review artifact: [LAN forwarding, recovery and safety boundaries](ARENA_SYNC_FORWARDING.md).

An independent opt-in sender preserves frozen recipients/endpoints/credentials,
durable claims and last-observed remote receipt/application state. Service migration
0006 is additive; no scoring model/package changed. Full Go race/local PostgreSQL
and HTTP/TLS checks, vet and all 16 backend v2 tests passed. Active environments,
databases and services remain unchanged.

Scope decision for review: event-wide streams are supported. The filtered-stream
safety contract is documented and rejection is tested, but proof/cursor wire
implementation remains unchecked and carries into Steps 7/8. No implicit skip is
allowed. UI provisioning/controls remain Step 9.

- [x] User review of Step 6 and its filtered-stream limitation before Step 7
      (complete-event scope confirmed 2026-11-24).

## Step 7 — cloud relay and subscriptions

- [x] Configure cloud capability with authenticated centralized-node subscriptions.
- [x] Append eligible complete-event feed entries in commit-safe order with whole-group boundaries;
      recheck current event/origin authorization on retrieval.
- [x] Implement bounded upload, long-poll retrieval and durable reception acknowledgments.
- [x] Persist reception/application cursors and subscription generations independently.
- [x] Enforce scope revocation and require explicit baseline/backfill for new generations;
      automatic snapshot/backfill execution remains Step 8.
- [x] Apply the confirmed complete-event scope to cloud feeds/replay and reject arena-filtered scopes.
- [x] Verify C1 -> cloud -> C2 and reverse flow while C1/C2 have no direct route;
      verify restart and disconnection catch-up; request step review.

Review artifact: [cloud relay, cursors and recovery](ARENA_SYNC_CLOUD.md).

Service migration 0007 adds durable pull/page/attempt state and commit-ordered
publication metadata. Cloud application precedes publication; local page reception
and scoring application have separate watermarks. New generations stop at an explicit
baseline gate. Provisioning helpers do not perform a snapshot or expose a public
baseline bypass. Cloud/pull flags remain opt-in; active databases/services are unchanged.

Verification (2026-11-27): full Go race/PostgreSQL/HTTP/TLS suite, all 17 backend v2
tests, Go vet, backend build/typecheck and FE typecheck passed. Documentation/OpenAPI
checks passed. No scoring entity/package or business migration changed.

- [x] User acceptance of Step 7 before starting Step 8 (continued 2026-11-27).

## Step 8 — scoped bootstrap, retention and resynchronization

- [x] Build ownership-scoped snapshots without deleting another node's data.
- [x] Establish consistent snapshot/replay watermarks and verify integrity.
- [x] Support resumable bounded snapshot transfer and post-snapshot replay.
- [x] Define feed/tombstone retention and operator-visible snapshot-required states.
- [x] Protect required history and revoke unauthorized snapshot/feed access.
- [x] Verify concurrent writes, interrupted snapshots, expired cursors and mixed-owner
      destinations; request step review.

Review artifact: [scoped snapshot recovery, retention and maintenance examples](ARENA_SYNC_SNAPSHOTS.md).

Service migration 0008 and private source metadata v4 add immutable recipient-bound
artifacts, resumed download checkpoints, exact original receipt proofs, owner-preserving
atomic merge and confirm-before-replay completion. Missing local-authority state,
incompatible schemas, ambiguous prerequisites and conflicts require reviewed recovery.
Retention is separately disabled by default; supported offline nodes and active
snapshot replay cuts protect needed history. Tombstones and identity receipts remain.

Snapshot runtime defaults off. No shared business model/package changes or npm release
were needed. Active databases, services and environment files were not changed.
Operator activation/retry/authority recovery and shared-catalog provisioning remain
Step 9; private metadata preservation is Step 11; small-machine capacity is Step 12.

Verification (2026-11-27): full Go race/PostgreSQL/HTTP suite and Go vet passed;
all 17 backend v2 tests, backend build/typecheck and FE typecheck passed.
Eight snapshot/retention integration scenarios cover a resumed multipage download,
fresh observer prerequisites/tombstones, mixed local ownership, concurrent export
writes, interrupted build/scoring completion, expired cursors, revoked/tampered
artifacts and post-cut replay after conservative pruning. OpenAPI JSON/internal
references, function-comment coverage and whitespace checks passed. Verification
used disposable schemas/listeners only; active application data remains intact.

- [x] User acceptance of Step 8 before starting Step 9 (continued 2026-11-28).

## Step 9 — management API and configuration UI

Review checkpoint 9.1: [peer setup, credentials, progress and safe retries](ARENA_SYNC_MANAGEMENT.md).
This checkpoint separates configuration from the ownership/provisioning work below;
**Step 9 is not complete and distributed activation remains disabled.**

- [x] Bind local node metadata to the immutable source ID and show actual running flags.
- [x] Save inactive immutable peer drafts, complete-event selections and explicit original writer IDs.
- [x] Implement reciprocal identity verification for paused configured peers without scoring access.
- [x] Encrypt outbound credentials; issue incoming credentials once with hashed storage and confirmed replacement.
- [x] Add super-admin/CSRF-protected v2 proxies, strict private endpoints and Swagger.
- [x] Display safe LAN, cloud and snapshot progress; confirm frozen-destination forwarding retries.
- [x] Check desktop/phone light/dark layouts and preserve the existing database integration section.
- [x] Review checkpoint 9.1 before proceeding with confirmed ownership provisioning/activation (continued 2026-11-28).

Checkpoint 9.2: [incoming queue, history and confirmed retry](ARENA_SYNC_RECOVERY_MANAGEMENT.md).

- [x] Add stable cursor pages for unresolved incoming groups and lazy attempt-history expansion.
- [x] Confirm/audit a failed incoming retry while preserving source receipts, ownership and sequence checks.
- [x] Preserve lifetime claim history across retry budgets; reject duplicate confirmations and live/applied work.
- [x] Confirm one designated planning owner for shared catalogs across events (user decision 2026-11-28).
- [x] Implement the confirmed shared-catalog policy with trusted new-record ownership provisioning
      (checkpoint 9.3, implemented for review 2026-11-29).
- [x] Complete and verify checkpoint 9.2 (user request 2026-11-28); full Step 9 activation remains disabled.

Checkpoint 9.2 verification (2026-11-28): full Go race/local PostgreSQL/HTTP tests,
Go vet, 21 backend v2 tests, 56 frontend tests, BE build/typecheck, FE build/typecheck
and focused lint passed. Final verification corrected dropped Axios cursor parameters
and nested response sanitization. Cookie/CSRF routes, audit rollback, equal-timestamp
pagination and predecessor fences are covered. Browser checks used the actual Axios
adapter with dummy HTTP data; PostgreSQL tests used disposable schemas.
No active environment, migration or distributed activation was changed.

Checkpoint verification (2026-11-28): full Go race/PostgreSQL/HTTP suite and Go vet
passed; targeted configuration and frozen-retry tests passed after the final changes.
All 19 backend v2 tests, BE build/typecheck, FE build/typecheck and focused UI lint
passed. Browser checks covered desktop/light and 390 px phone/dark layouts, required
fields, three-dot actions and retry confirmation using temporary dummy adapters.
OpenAPI references, function comments and whitespace checks passed. The temporary
preview was cleaned up. Existing asset/bundle build warnings are recorded separately.
No active database migration or distributed activation was performed.

Checkpoint 9.3: [authority registry and new-record provisioning](ARENA_SYNC_AUTHORITY.md).
User decisions (2026-11-29): reserved catalog scope `000…0`; undelegated arena execution defaults
to the event planning owner; only the catalog owner creates events; registry configured per node
with a fingerprint compared during identity verification.

- [x] Add scoring metadata v5 registry, provisioning function and bind trigger; provision incoming creations
      from the receiver's own registry with visible mismatch/absence states.
- [x] Add create-only first planning owner assignment, fingerprinted identity verification, v2 proxies,
      Swagger and the Ownership tab; add the missing `category.code` policy field.
- [ ] User review of checkpoint 9.3 before baseline ownership/transfer/activation work.

Checkpoint 9.3 verification (2026-11-29): full Go race/local PostgreSQL/HTTP suite and vet; 23 backend
v2 tests with peer metadata enabled (including real-schema creation through the production repository
and Finish on v5); 57 frontend tests, FE/BE build/typecheck and focused lint passed. Browser layout check
of the new tab was not performed. No active database, service or environment was changed.

Checkpoint 9.4: [confirmed activation](ARENA_SYNC_ACTIVATION.md); checkpoint 9.5:
[arena delegation and unassigned schedules](ARENA_SYNC_DELEGATION.md). Both verified 2026-11-29 (full Go race
suite/vet, 24 backend v2 tests with peer metadata, 58 frontend tests, builds, lint).

- [x] Add node capabilities, peer connection tests, scope selection and confirmed activation.
- [x] Provision new-record bindings/grants with business creation and coordinate arena
      reassignment/authority transfer before allowing distributed activation (9.3–9.5).
- [x] Support unassigned-arena draw initialization and later fenced execution assignment;
      enforce stable bracket topology while arena execution is delegated (9.5).
- [x] Validate shared catalog ownership and high-volume draw/schedule transactions
      against event scoping, transaction size and dependency-cycle support before activation.
      (9.5: limits raised to 4 096 changes / 4 MiB per group with service migration 0010; a 3 000-change group
      is 1.33 MB; index-defeating `id::text` lookups removed; dependency cycles still need explicit handlers.)
- [x] Expose safe connectivity, backlog, accepted/applied progress and retry history
      (delivery and cloud-pull attempt history added 2026-11-29).
- [ ] Show conflicts, predecessor waits, bootstrap and resynchronization actions.
- [x] Keep secrets server-side and reuse existing super-admin/CSRF boundaries.
- [x] Document APIs in Swagger; verify controls against actual service state
      (Swagger for every route; multi-process acceptance drives the real management API).
- [x] Verify UI refresh persistence and regression of existing database integrations;
      request step review.

## Step 10 — scoring UI change notifications

Step 10 review: [scoring UI change notifications](ARENA_SYNC_NOTIFICATIONS.md).

- [x] Publish scoped notifications after committed incoming application.
- [x] Connect the local backend and authenticated frontend with reconnect recovery.
- [x] Map affected entities to TanStack query prefixes and coalesce invalidations.
- [x] Verify active views update, idle views remain cached and reconnection repairs missed
      notifications without broadcasting sensitive row contents; request step review.

## Step 11 — deployment and operator documentation

Step 11 guide: [deployment and operations](ARENA_SYNC_OPERATIONS.md).

- [x] Extend environment validation and Ansible templates for roles, scopes and secrets
      (pre-flight role assertions verified with an Ansible harness; role presets in the example inventory).
- [x] Document LAN/cloud transport setup, first installation, upgrades and key rotation.
- [x] Provide topology setup and backup/restore/rejoin runbooks.
- [x] Preserve service-owned scoring metadata in Prisma diffs and business migrations;
      reject generated plans that drop required peer tables/functions/triggers.
- [x] Keep peer synchronization disabled by default until explicitly configured.
- [x] Document cloud-view behavior; cloud-originated operational commands remain deferred.
- [x] Verify fresh and existing-node deployment locally (real binary: fresh 1–10, repeat, check; simulated
      version-9 node upgraded with data kept; `install-peer-metadata` repeatable); request step review before
      deployment to any external host.

## Step 12 — multi-node acceptance and resource verification

Step 12 evidence: [multi-node acceptance and resources](ARENA_SYNC_ACCEPTANCE.md) (2026-11-29).

- [x] Run isolated arena A1/A2, C1, C2 and cloud instances with independent databases.
- [x] Verify local and inter-centralized forwarding without a direct C1/C2 connection.
- [x] Verify outages, duplicates, partial failures, schema mismatch and restart recovery
      (acceptance for outage/restart/duplicates; integration suites for partial failures and schema mismatch).
- [x] Verify ownership fencing, conflicting versions and snapshot/cursor recovery.
- [x] Measure memory, connection counts, backlog drain and scoring API responsiveness
      against the shared 3 GB RAM target with bounded concurrency.
- [x] Re-run relevant Go race/vet, backend and frontend regressions (2026-11-29: Go race/vet, 29 backend v2,
      full backend 68/0 failed (4 gated skips), 61 frontend tests, builds, lint).
- [x] Record evidence and remaining limits.
- [ ] Final operator acceptance on target hardware/network (operator decision).

## Deferred scope

- [ ] Arena/table-filtered feed proofs and scoped replay, if needed beyond the confirmed complete-event rollout.
- [ ] General external API/webhook destinations with endpoint testing and safe retries.
- [ ] Cloud-originated operational command UI and authority acknowledgment workflow.
- [ ] Automated ownership transfer during network partitions.
- [ ] Higher concurrency or broker adoption justified by measured resource requirements.

## Review log

| Step | Implementation status | User review | Evidence / remarks |
| --- | --- | --- | --- |
| 0 | Documentation complete | Accepted 2026-11-24 | Design and sequence approved. |
| 1 | Models, ports, tests and examples complete | Accepted 2026-11-24 | ARENA_SYNC_MODELS.md. |
| 2 | Storage migrations and installers complete | Accepted 2026-11-24 | ARENA_SYNC_STORAGE.md. |
| 3 | Scoped capture, ownership guards and replay complete | Accepted 2026-11-24 | ARENA_SYNC_LOCAL_CAPTURE.md; activation constraints remain in Steps 5/9. |
| 4 | Authenticated receiver and durable acceptance complete | Accepted 2026-11-24 | ARENA_SYNC_RECEIVER.md; opt-in listener. |
| 5 | Atomic scoring application, projection and recovery complete | Accepted 2026-11-24 | ARENA_SYNC_APPLICATION.md; opt-in role. |
| 6 | Event-wide LAN forwarding, receipts and recovery implemented | Accepted with complete-event scope 2026-11-24 | ARENA_SYNC_FORWARDING.md; filtered proofs deferred. |
| 7 | Complete-event cloud publication, retrieval and cursor recovery implemented | Accepted 2026-11-27 | ARENA_SYNC_CLOUD.md; complete-event scope confirmed. |
| 8 | Ownership-preserving baseline recovery and bounded conservative retention implemented | Accepted 2026-11-28 | ARENA_SYNC_SNAPSHOTS.md; default off, no active database changes. |
| 9 | Setup, incoming recovery and authority provisioning checkpoints; transfer/activation pending | 9.1/9.2 accepted 2026-11-28; 9.3 pending review | ARENA_SYNC_MANAGEMENT.md, ARENA_SYNC_RECOVERY_MANAGEMENT.md, ARENA_SYNC_AUTHORITY.md; no distributed activation. |
| 9 (9.3–9.5) | Provisioning, activation, delegation, history | Pending review | ARENA_SYNC_AUTHORITY.md, ARENA_SYNC_ACTIVATION.md, ARENA_SYNC_DELEGATION.md. |
| 10 | Live UI refresh after incoming commits | Pending review | ARENA_SYNC_NOTIFICATIONS.md. |
| 11 | Deployment validation, metadata command, migration guard, runbooks | Pending review | ARENA_SYNC_OPERATIONS.md. |
| 12 | Five-process acceptance, resources, regressions | Pending operator acceptance | ARENA_SYNC_ACCEPTANCE.md. |
