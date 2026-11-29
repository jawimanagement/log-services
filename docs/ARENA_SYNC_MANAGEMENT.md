# Peer management — Step 9 configuration checkpoint

Status: first management checkpoint implemented for review (2026-11-28).
Step 8 was accepted by the request to continue. **Step 9 remains in progress.**
No active database migration, deployment, package release, role activation or
ownership assignment was performed during this implementation.

## Implemented in this checkpoint

- Local node labels/capabilities bound to the immutable configured source ID.
- Saved, disabled peer drafts with explicit complete-event and permitted-origin selections.
- Immutable connection revisions, encrypted write-only outbound credentials and stale-edit checks.
- Reciprocal identity verification over the actual bounded peer HTTP transport.
- Confirmed one-time incoming credential issuance/replacement and traffic pause.
- Safe LAN/cloud/snapshot progress in the existing Configuration → Log Service page.
- Confirmed forwarding retries on the original unchanged authorized destination.
- Super-administrator authorization, existing cookie/CSRF protection and Swagger documentation.
- Metadata-only configuration audit records, including verified operator identity.

The UI displays saved responsibilities separately from the executable's running
role flags. Saving metadata does not restart the process, change source guards,
create routes/grants/subscriptions, transfer ownership or enable distributed writes.
The activation action remains disabled and the management API reports the remaining
activation concerns explicitly. There is no public activation bypass in this checkpoint.

## Structure and rules

| File / directory | Responsibility |
| --- | --- |
| internal/application/peerconfig/contracts.go | Commands, safe read models and narrow storage/vault/probe ports. |
| internal/application/peerconfig/service.go | Validation, immutable revisions, secret handling and identity-test orchestration. |
| internal/infrastructure/postgres/peer_config.go | Transactional management storage and safe retry cycles. |
| internal/infrastructure/postgres/peer_identity.go | Minimal identity probe authorization, separate from business access. |
| internal/infrastructure/peerclient/identity.go | Fixed-path, bounded, authenticated identity request. |
| internal/presentation/httpapi/peers.go | Private management routes, strict complete JSON envelopes and stable errors. |
| internal/presentation/peerhttp/identity.go | Recipient-issued probe identity endpoint. |
| webadmin/server/src/application/v2/peer-configuration.ts | Super-admin use cases, independent of transport. |
| webadmin/server/src/shared/v2/peer-configuration.ts | Exact requests and sanitized response schemas. |
| webadmin/server/src/presentation/http/v2/peer-configuration.ts | Existing cookie, CSRF and response boundary integration. |
| webadmin/server/src/presentation/http/v2/peer-openapi.ts | Swagger derived from the same DTO schemas. |
| webadmin/src/application/v2/peer-configuration.ts | Frontend application ports and safe read types. |
| webadmin/src/infrastructure/api/v2/peer-configuration.ts | Dedicated v2 Axios adapter and write invalidation prefixes. |
| webadmin/src/presentation/v2/PeerSynchronization.tsx | Configuration, confirmation and one-time credential dialogs. |
| webadmin/src/presentation/v2/PeerConnectionForm.tsx | Disabled peer draft editor and explicit event/origin selections. |
| webadmin/src/presentation/v2/LocalNodeForm.tsx | Local node metadata form. |
| webadmin/src/presentation/v2/PeerSynchronizationProgress.tsx | Separate forwarding, cloud and snapshot observations. |

Comments precede named functions. Domain/application packages do not depend on
HTTP, pgx or React. Configuration repositories do not expose replication payloads.
Network requests never occur inside scoring transactions or management edit locks.

```go
// ConfigurePeerSetup binds only the dependencies used by operator configuration.
func ConfigurePeerSetup(store peerconfig.Store, vault peerconfig.Vault,
    probe peerconfig.Probe, sourceID string) *peerconfig.Service {
    return &peerconfig.Service{Store: store, Vault: vault, Probe: probe, SourceID: sourceID}
}
```

```ts
// Ordinary non-secret writes use the existing prefix invalidation helper.
const pause = useV2Write(api.logService.peers.pausePeer);
await pause.mutateAsync(peer.id); // Invalidates active Log Service reads only.
```

```ts
// Credential-bearing inputs/outputs deliberately stay outside TanStack mutation caches.
const action = api.logService.peers.savePeer;
await action.execute(input);
form.setFieldValue("token", "");
await invalidateV2(queryClient, action.invalidates);
```

## API boundary

The private service remains loopback-only behind the management bearer token.
The browser uses the authenticated scoring backend; it never receives that token.
All writes carry the verified operator ID and require CSRF at the scoring boundary.

| Browser / v2 path | Private service path | Behavior |
| --- | --- | --- |
| GET /v2/log/service/peers | GET /v1/peers | Safe configuration, startup flags and activation concerns. |
| PUT /v2/log/service/peers/node | PUT /v1/peers/node | Save local labels/capabilities with base revision. |
| POST /v2/log/service/peers | POST /v1/peers | Save a disabled immutable peer draft. |
| POST /v2/log/service/peers/:id/test | POST /v1/peers/:id/test | Verify the exact saved revision's recipient identity. |
| POST /v2/log/service/peers/:id/credential | POST /v1/peers/:id/credential | Confirm replacement and return new incoming token once. |
| POST /v2/log/service/peers/:id/pause | POST /v1/peers/:id/pause | Confirm traffic pause, retaining durable work. |
| POST /v2/log/service/peers/forwarding/:id/retry | POST /v1/peers/forwarding/:id/retry | Confirm another cycle for the same failed delivery. |

Configuration forms use bounded names, URLs, role selections and canonical ULIDs.
The Go management boundary rejects duplicate, unknown, missing, incorrectly cased,
null or trailing fields before executing a command. Maximum command size is 32 KiB;
two simultaneous connection probes are admitted. Management probe deadline is
12 seconds; the existing peer client bounds each network request at 8 seconds.
Private errors never return SQL text, submitted bodies, token values or remote bodies.

`GET /v1/sync/identity` is a minimal authenticated peer endpoint returning only
`{node:{id,name,capabilities},protocol_version}`. It accepts a valid recipient-issued
credential for a **paused** configured peer so both sides can finish setup without
first enabling business access. It observes revocation and expiration. All existing
group/feed routes retain their ordinary enabled-peer/grant checks; passing this
probe grants no event access and does not prove ownership or baseline readiness.

URLs use the existing transport policy: verified HTTPS, or explicit configured LAN/
development HTTP. Redirects and ambient proxies are disabled. A probe always uses
one fixed identity path and requires the expected recipient node ID/protocol.
Only a super administrator can specify these endpoints; arbitrary unauthenticated
callers cannot use the probe as an outbound proxy.

## Pairing workflow

1. Open Configuration → Log Service on each installation and configure its stable
   local node label/responsibilities. The ID comes from the orchestrator's source ID.
2. Create disabled peer drafts using the other installation's node ID and listener
   root address. Select complete events and every original writer that peer may relay.
3. On each draft, explicitly issue an incoming credential. It replaces earlier incoming
   credentials for that peer. Transfer it securely to the intended other installation.
4. Save that received token into the other installation's outbound draft, then verify
   the saved recipient identity. A changed connection revision requires a new test.
5. Keep activation disabled until the next ownership/provisioning checkpoint is reviewed.

Peer listeners and runtime roles still require their explicit startup settings.
An installation cannot answer an identity probe if its listener has not been enabled
by its deployment configuration. The UI reports running flags rather than pretending
that changing a capability label changes the process.

New incoming credentials contain 32 random bytes, are stored only as SHA-256 hashes
and expire after 90 days. Outbound tokens use the existing purpose-separated encrypted
vault envelope bound to the immutable credential revision. Reads return only presence
flags. Incoming token issuance returns plaintext once through a no-store confirmed
mutation; its modal state is cleared on close. This necessary operator handoff is the
only credential readback. Tokens are absent from configuration queries, audits,
TanStack query/mutation caches and browser storage.

Credential replacement is restricted to paused peers. Active peers must be paused
before connection editing. Older revisions and credentials remain available for
frozen delivery history; a saved draft never silently reroutes existing obligations.
Revoked peers and changed local identities require reviewed recovery.

## Retry and progress semantics

Forwarding progress distinguishes delivery acceptance from the recipient's last
observed scoring application. Cloud reception, application and acknowledged cursors
remain separate. Snapshot rows show direction, pages, bytes and safe diagnostics.
Progress views contain no original business payloads or protected authorization data.

A forwarding retry requires a locally applied original group, an attention-required
undelivered obligation, no running claim and its unchanged, enabled, unrevoked route,
peer and credential. It increments the retry cycle and clears the cycle's attempt
count while preserving original identity, endpoint and attempt history. Sender-time
authorization checks still run. Delivered groups, queued work and changed/revoked
destinations cannot be retried through this action. Predecessors are never skipped.

Checkpoint 9.2 adds [incoming queue/history and confirmed recovery](ARENA_SYNC_RECOVERY_MANAGEMENT.md).
Detailed forwarding/cloud/snapshot attempt browsing and snapshot refresh remain pending.

## Migration and remaining activation work

Service migration 0009 adds local metadata revisions, peer draft revisions and
metadata-only operator audit history, plus a current-revision reference on peers.
It enables no peer, source guard, route or subscription. The standard installer
verifies upgrade/repair and refuses empty recreation of missing durable tables.
There are no scoring business model changes or npm dependency changes.

Pending work before completing Step 9:

- Provision event planning and arena execution authority, including new-record creation.
  (New-record provisioning and first planning owners: [checkpoint 9.3](ARENA_SYNC_AUTHORITY.md).)
- Handle unassigned-arena draw initialization and later fenced arena assignment.
- Coordinate authority transfer without last-arrival ownership replacement.
- Validate shared catalogs, stable bracket topology, high-volume writes and dependency cycles.
- Add confirmed route/grant/cloud subscription/pull activation using current tests and baseline gates.
- Add remaining forwarding/cloud/snapshot history, snapshot refresh/retry, support expiry
  and retention controls with reviewed transitions. Incoming retry/history ships in checkpoint 9.2.
- Verify the complete activated workflow with actual service state after those flows exist.

These are functional prerequisites, not a UI-only disabled flag to remove later.
The existing 256-change/1 MiB group limits and ownership guards must remain intact.

## Verification

Go tests use disposable source/service schemas and HTTP listeners. They verify reciprocal
paused-node pairing, hashed/encrypted secret isolation, credential revocation, immutable
identity, stale edits, invalid transport, strict private bodies, unchanged scoring
authorization, additive migrations and frozen-destination retries with retained history.
Backend tests verify administrator authorization, protected-field stripping, exact
Swagger coverage and confirmation validation. The complete backend suite now has 19 tests.

Browser verification used a separate temporary Vite preview and dummy adapters, including
light/dark rendering, a 390 px phone viewport, required-field errors, table actions,
retry confirmation and a clean console after fixing the new modal deprecation warning.
The page's document width remained 390 px; table content scrolls within its container.
The temporary preview server, browser tabs and fixture files were removed afterward.
No live operator credential was used or generated by the browser check.

Final command results are recorded in [the implementation checklist](ARENA_SYNC_PLAN.md).

Verified 2026-11-28: full Go race/integration suite, Go vet, targeted configuration/
retry tests, all 19 backend tests, backend build/typecheck, frontend build/typecheck,
focused UI lint and OpenAPI/reference checks passed. Database effects were confined
to disposable test schemas; browser mutations used dummy in-memory adapters.

Observed frontend build follow-ups: the unchanged `/v2/main.svg` reference is unresolved
at build time, and the existing legacy admin chunk exceeds Vite's warning threshold.
The build succeeds; these are tracked separately in the backend TODOS.md rather than
mixing asset/bundling changes into peer management.
