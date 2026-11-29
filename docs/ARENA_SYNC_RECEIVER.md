# Peer receiver and authentication — Step 4 review

Status: implemented and verified with temporary listeners and database schemas.
The active service binary, environment and databases have not been changed.
The peer listener remains disabled unless explicitly configured.

## Boundary and endpoint

`POST /v1/sync/groups` accepts exactly one complete original transaction group.
The default peer address is `127.0.0.1:3011`. It is independent of the existing
private management listener at `127.0.0.1:3010`.

The receiver mounts no management routes, user authentication, browser cookies,
database configuration, scoring writes or raw inbox browsing. It has no CORS
allowlist; peers are service clients. Management stays loopback-only. Both
listeners are supervised by the same executable and drain together on shutdown
or when one listener fails.

The [OpenAPI specification](PEER_API.openapi.json) documents the endpoint and
protocol schemas. It can be used for contract inspection/client tooling. No
public Swagger UI or browser proxy has been added to the peer listener.

| Response | Meaning |
| --- | --- |
| 202 | Durable acceptance; acknowledgment binds origin/group/digest and reports current application state. |
| 400 | Invalid envelope, integrity, unsupported protocol or field/scope combination. |
| 401 | Missing, invalid, expired or revoked incoming credential. |
| 403 | Some part of the group is outside current scope/origin delegation, or tries to invent a local-origin group. |
| 409 | Same identity with different content, or conflicting origin transaction/sequence identity. |
| 413 | Wire body exceeds its bounded size. |
| 415 | Unsupported content type, charset or content encoding. |
| 429 | Fixed concurrency/rate admission is full; Retry-After is supplied. |
| 503 | Global processing is paused or durable storage is unavailable. Paused responses include Retry-After. |

A 202 response never claims the change was applied to scoring or forwarded.
Without the separately enabled [Step 5 application role](ARENA_SYNC_APPLICATION.md),
newly accepted remote groups remain received and their forwarding obligations
remain blocked_application. After a missing response, retransmit
the exact original identity and content rather than generating a new change.

## Implementation map and dependency direction

| File | Responsibility |
| --- | --- |
| internal/application/peersync/receive.go | Incoming structural/field validation and narrow authentication/acceptance ports. |
| internal/infrastructure/postgres/peer_receiver.go | Token verification, locked live authorization, atomic inbox acceptance and duplicate receipts. |
| internal/infrastructure/postgres/peer_routes.go | Shared route-membership capture for local and received groups. |
| internal/presentation/peerhttp/json.go | Strict transport decoding before typed data can lose information. |
| internal/presentation/peerhttp/handler.go | Endpoint, resource admission, credential parsing and safe response mapping. |
| internal/presentation/peerhttp/server.go | Separate bounded HTTP/TLS listener and shutdown lifecycle. |
| internal/infrastructure/config/peer.go | Explicit listener opt-in and immutable process settings. |
| cmd/log-services/listeners.go | Composition supervising both listeners without mixing their routes. |

Domain/application packages import no PostgreSQL or HTTP packages. The HTTP
adapter consumes narrow application interfaces. PostgreSQL owns transactions,
constraints and row-lock semantics. No new dependency or framework was added.

The composition pattern is intentionally small:

```go
// BuildPeerHandler wires trusted storage ports into the peer-only transport.
func BuildPeerHandler(store *postgres.Store) http.Handler {
    receiver := peersync.Receiver{Store: store}
    return peerhttp.Handler(store, receiver)
}
```

Authentication precedes receive; acceptance still reauthorizes inside its own
transaction. Do not replace that check with a prior HTTP-only permission test.

## Incoming credentials and delegation

Incoming credentials are separate from encrypted outbound connection secrets
and from the management API token. Their wire format is:

```text
Authorization: Bearer <credential ULID>.<base64url token>
```

The token contains 32 uniformly random bytes, encoded as 43 unpadded base64url
characters. Persist only SHA-256 of those bytes. Tokens must be generated using
a cryptographically secure random generator; this verifier is not a password
hashing scheme for human-selected secrets. Full bearer values must never enter
operational logs, list responses or the frontend query cache.

The credential ID resolves a configured peer identity in storage. The body and
arbitrary sender headers cannot choose that identity. A peer must be enabled;
the credential must be unexpired and unrevoked. Comparison uses constant-time
digest verification, and authentication is not cached.

An incoming grant defines explicit event/arena scopes and original node IDs that
the peer may deliver. There is no wildcard origin delegation. Centralized/cloud
relays preserve approved original identities without needing a direct connection
to every original arena. Partial authorization rejects the whole group.

This is authenticated hop-by-hop delivery with explicit relay trust. A delegated
relay is trusted to preserve the original event: SHA-256 content integrity does
not prove an original-node signature. If a future deployment uses untrusted
relays, add reviewed end-to-end origin signatures before granting delegation.
Actual current business ownership/version checks run in the separate Step 5 application transaction.

Rotation creates a new credential ID/token, optionally overlaps both credentials,
then revokes the old revision. Never replace a token hash in-place under an old
credential ID. Scope changes create a new grant revision; disable/revoke the
previous one. UI/provisioning operations are Step 9, not exposed receiver routes.

## Forward migration 0004

The service initializer adds two tables through a new forward migration:

- log_service_peer_inbound_credentials: peer, token digest, expiry and revocation.
- log_service_peer_inbound_grants: immutable revision, event/arena scopes,
  delegated origins, disabled default and revocation.

The original group also records its first incoming credential/grant revision for
authorization provenance; local groups retain NULL metadata.

There are now 24 managed service tables, plus the separate history/River tables.
Migrations 0001–0003 and scoring metadata migrations are unchanged. No public
entity, Prisma business model or shared npm package version changed.

Version-aware verification supports fresh install and upgrades from older service
versions. Missing durable receiver tables require recovery rather than being
silently replaced empty. Compatible index/constraint repair uses the existing
verified repair mechanism. Older binaries reject the newer installed history.

## Atomic acceptance and revocation

The acceptance adapter validates/seals content before entering one service
database transaction:

1. Lock and check global processing control. Paused processing accepts no groups.
2. Lock the live peer, credential and enabled grant; recheck expiry/revocation.
3. Validate every change's scope and the delegated original node identity.
4. For a matching existing origin/group/digest, return its persisted state.
5. Otherwise insert the canonical bytes and received application record.
6. Freeze complete eligible forwarding obligations as blocked_application.
7. Commit, then return the receipt.

Ordinary revocation/scope updates acquire conflicting row locks. A revocation
that commits first is observed; one started after acceptance takes its locks
waits for that transaction. Expiry is checked at the authorization decision.
No stale cached Principal bypasses that transaction check.

Concurrent identical requests converge through the origin/group unique key.
Retries never resample destinations. Identity/content collisions and conflicting
transaction/sequence identities return 409. New groups claiming this local
node's origin are forbidden; an already captured matching local group can be
acknowledged only after ordinary incoming authorization succeeds.

Forwarding excludes the immediate sender, original node and local installation.
Routes must authorize every change in the group. Active outbound revision and
credential membership are locked and frozen in the same transaction. A failure
while freezing routes rolls back the inbox/application inserts and returns no
success acknowledgment. No network delivery or scoring side effect occurs here.

## Input and resource limits

- Exactly one uncompressed application/json document, optionally charset UTF-8.
- Case-sensitive required protocol member names; unknown members, duplicate names,
  null required scalars and trailing values are rejected before typed acceptance.
- Duplicate detection covers nested patch JSON, not only the envelope.
- At most 256 changes, 1 MiB canonical group content and 1 MiB + 4096 wire bytes.
- Four admitted requests at once; global 32 requests/second with burst 64.
- At most 64 open sockets, including clients that have not completed headers.
- Header limit 8192 bytes; finite header/body/request/write/idle deadlines.
- Ten-second handler deadline and a three-second PostgreSQL lock deadline.

The rate limiter uses fixed memory rather than creating entries for arbitrary
claimed peers. Busy/paused responses are backpressure; Step 6 must treat them
as waiting conditions instead of rapidly exhausting the three-attempt budget.
Disk backlog retention/quotas remain later operational work; a failed durable
commit cannot return 202.

All error responses use allowlisted codes. SQL, connection details, raw adapter
messages, source payloads and tokens are not returned. The receipt exposes no
captured scoring fields. Trusted proxy headers are not used for identity.

## Configuration and local review

The existing environment remains untouched. The example now documents:

```dotenv
LOG_SERVICE_PEER_ENABLED=false
LOG_SERVICE_PEER_HTTP_ADDRESS=127.0.0.1:3011
LOG_SERVICE_PEER_TLS_CERT_FILE=
LOG_SERVICE_PEER_TLS_KEY_FILE=
```

Enablement requires one valid stable local node in the service database,
provisioned peers/incoming credentials/grants and enabled global processing.
Without a local identity, the executable refuses peer startup. Without valid
credentials/grants, requests are rejected. Simply enabling the listener does
not enroll or trust another machine.

Local HTTP is supported. Bind the intended LAN interface for arena traffic.
Cloud exposure requires TLS, either through the native certificate/key pair or
a trusted terminating proxy that forwards only peer routes. A wildcard binding
can also expose other interfaces; management must remain on loopback. Plain
HTTP carries bearer credentials and data in readable form on that network.

The generic Ansible environment template already renders the new settings;
the inventory example documents them. Full role deployment and operator setup
remain Step 11/Step 9. No existing service was restarted or deployed here.

For a repeatable isolated review:

```sh
LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test -race ./internal/infrastructure/postgres -run TestIncoming -count=1
go test -race ./internal/presentation/peerhttp
```

These tests provision temporary identities and schemas, exercise the real HTTP
handler and acceptance adapter, then remove their fixtures. They do not generate
production credentials or activate peer mode in scoring_local.

## Verification and next step

Checks cover valid HTTP acceptance, strict JSON and size rejection, authentication,
expiry/rotation/revocation, whole-group arena scope, undelegated origins, local
origin spoof rejection, global pause, identity collisions, concurrent duplicate
requests, lost acknowledgment replay and acceptance rollback after routing failure.
Real local HTTP and verified TLS listeners exercise cancellation and connection
admission shutdown. Existing Go regressions remain covered by the full race suite.

[Step 5](ARENA_SYNC_APPLICATION.md) now implements scoring application with current
ownership/version checks, atomic effects/receipts, audit echo prevention and
recovery. It includes deterministic cross-arena winner projection and existence-only
identity prerequisites. The role remains opt-in and requires complete event-wide
streams and provisioned ownership/baselines. Peer sending, cloud feeds and UI peer
configuration follow the [Step 6 sender](ARENA_SYNC_FORWARDING.md), Step 7 cloud
feed and Step 9 UI respectively. Step 6 also adds the read-only authenticated
GET /v1/sync/groups/{origin_node_id}/{group_id} receipt endpoint; reads remain
available while global processing is paused and recheck current delegation.

Verification completed on 2026-11-24: full `go test -race ./... -count=1`
with LOG_SERVICE_TEST_ENV_FILE set to the local environment passed, including
PostgreSQL and HTTP/TLS checks. `go vet ./...`, formatting, documentation links
and protocol/OpenAPI field alignment checks passed. All fixtures were temporary.
