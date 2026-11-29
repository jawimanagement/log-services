# Arena synchronization models and protocol — Step 1 review

Status: implemented domain contracts and tests; not connected to the running service.
See [design](ARENA_SYNC_DESIGN.md) and [progress](ARENA_SYNC_PLAN.md).

## Code map and dependency rule

| File | Responsibility |
| --- | --- |
| `internal/domain/peersync/node.go` | Stable node identity, combinable capabilities, scoped peers and route revisions. |
| `internal/domain/peersync/group.go` | Versioned origin transaction, field patches, tombstones and structural validation. |
| `internal/domain/peersync/integrity.go` | Bounded JSON normalization, duplicate-key rejection and SHA-256 identity/content binding. |
| `internal/domain/peersync/progress.go` | Inbox, application receipts, forwarding, ownership, subscriptions, cursors and acknowledgment contracts. |
| `internal/application/peersync/ports.go` | Narrow consumer-owned acceptance, application, capture, completion, delivery and feed ports. |
| `internal/domain/peersync/protocol_test.go` | Invariant and replay-integrity verification. |

Domain imports only Go standard packages. Application depends on domain and
context; neither package imports PostgreSQL, River, HTTP or the existing runtime.
The existing `source` and `delivery` models are unchanged. No adapters are implemented
for these new ports yet. Do not advertise them as working endpoints.

## Model decisions for review

- IDs use canonical uppercase 26-character ULIDs, matching existing scoring IDs.
  A combined arena/centralized installation has one stable Node.ID and two capabilities.
- A group belongs to one event and one original transaction. Origin sequence is
  per origin/event stream; it is not a global ordering or cloud cursor.
- The original transaction ID is opaque provenance (for example `pg:1234`).
  Stable group/change IDs must be persisted at origin capture, never regenerated
  on retry. Deduplicate by `(origin_node_id, group_id)` and bind the digest.
- Every mutation carries its owner, authority epoch and expected/resulting version.
  Versions are separate per entity and planning/execution scope. The origin must
  be the owner; intermediate relays preserve that origin.
- Counter values are bounded to 2^53-1 for exact JavaScript interoperability.
  A mutation advances its scope version by exactly one; initial creation starts
  with expected 0, result 1. Epochs start at 1.
- A patch is a map of top-level field names. Omission preserves a field; JSON
  null explicitly clears it. Nested field values replace the complete nested
  value: `properties` needs an explicit ownership-aware handler before it can
  combine planning and execution content safely.
- A delete has no fields. Keep its epoch/version as a tombstone rather than
  forgetting the record. Mixed-ownership deletion requires an explicit handler.
- One group coalesces repeated edits to the same entity/scope. Distinct scopes
  on the same entity may coexist if independently authorized.
- Internal dependencies reference distinct earlier change IDs in the same group;
  forward references/cycles are rejected. External prerequisites must already
  exist or wait for version/dependency recovery. Do not invent prerequisite
  writes or copy unvalidated foreign row snapshots into the peer protocol.
- Scope with AllArenas=false requires explicit positive arena numbers. Arena 0
  is event-wide planning and requires AllArenas=true. Empty lists are never
  implicit wildcards. Whether narrower planning permissions are useful is a
  future authorization decision.
- Routes have immutable revision IDs, but send-time authorization must still
  honor current revocations. CredentialRef references protected storage, not
  plaintext keys. HTTP endpoints and credential validation are Step 4 work.

## Proposed authority matrix

This is a proposal for Step 3 field-level review, not active enforcement.

| Entity / field family | Default authority |
| --- | --- |
| events; participant/participant_team; athletes; contingent; draw | Event planning authority. |
| category, age_group, weight_class, weight | Event planning authority for the event's catalog projection. |
| match_schedule arena/number/date/session and bracket references | Event planning authority. |
| match_schedule execution status, scores, winner and result propagation | Assigned arena, with explicit next-match propagation rules. |
| match_schedule_calls; scores; final_score; winner | Assigned arena. |
| weight_verification and weight_verification_calls | Proposed assigned arena; confirm event-level verification-desk ownership before enforcement. |
| users, roles, sessions, passwords, audit and service infrastructure | Excluded from peer business replication. |

The 17 business entity names are a structural allowlist, not blanket field
authorization. Each application handler still needs its entity/field permissions,
schema validation and current owner/epoch/version check. Catalog rows shared
between events must have one consistent authority; event scoping alone does not
make independent ownership of the same physical row safe.

Cross-event transactions cannot be silently split without losing atomicity.
The first protocol supports single-event groups only. Capture must reject or
visibly quarantine unsupported cross-event/global operations until an explicit
contract is reviewed. Existing local writes are unaffected in this step.

## Example payload and coding pattern

The following body is an unsigned example. A sender computes Digest before
transmission; receivers reject an empty or mismatched digest.

```json
{
  "protocol_version": 1,
  "payload_version": 1,
  "id": "01M80TQZZWD6H6T8Q3KF7XHY30",
  "origin_node_id": "01M80TQZZWD6H6T8Q3KF7XHY39",
  "origin_transaction_id": "pg:1234",
  "event_id": "01M80TQZZWD6H6T8Q3KF7XHY30",
  "sequence": 1,
  "changes": [{
    "id": "01M80TQZZWD6H6T8Q3KF7XHY31",
    "entity": {"kind": "match_schedule", "id": "01M80TQZZWD6H6T8Q3KF7XHY31"},
    "arena": 1,
    "scope": "execution",
    "version": {
      "owner_node_id": "01M80TQZZWD6H6T8Q3KF7XHY39",
      "epoch": 1,
      "expected": 0,
      "result": 1
    },
    "operation": "patch",
    "fields": {"status": "running"},
    "dependencies": null
  }],
  "digest": ""
}
```

The golden digest for this exact example is
`79358bfc5c98752cdf7d4d5f5b0c6e488ab2da0775c9e61a0fa5eb261d1ed6ae`.
`TestProtocolGoldenDigest` pins this value; protocol encoding changes must be
reviewed rather than silently replacing the expected hash.

```go
// PrepareGroup seals structurally valid origin content before durable capture.
func PrepareGroup(group peersync.Group) (peersync.Group, error) {
    digest, err := group.ContentDigest()
    if err != nil {
        return peersync.Group{}, err
    }
    group.Digest = digest
    return group, group.Validate()
}
```

Types contain maps/slices for readable JSON; Go does not make them immutable.
Ports must copy or serialize accepted values before retaining them. Never mutate
a captured group, recalculate its identity during forwarding, or log its payload.
Validation is a domain contract, not a replacement for trusted authentication.

## Integrity profile v1

CanonicalBytes validates the typed group, JSON-encodes it, removes the top-level
digest field, recursively sorts object keys through Go encoding/json, and removes
insignificant whitespace. SHA-256 is encoded as 64 lowercase hexadecimal digits.
It covers all original content; immediate sender metadata is outside the group.

This profile uses Go JSON string escaping and preserves JSON number spelling:
`1` and `1.0` intentionally have different digests; object key order and whitespace
do not. Array order is significant; null and [] are different. It is not RFC 8785.
Other-language senders must reproduce this profile or reuse verified golden
vectors before protocol interoperability is enabled. Integrity hashes do not
authenticate the sender; authenticated transport and scoped credentials remain required.

Limits: at most 256 changes and 1 MiB for the encoded typed group with an empty
digest; JSON nesting at most 32. The transport must separately bound the complete
wire body and reject unknown/duplicate envelope keys before decoding into a Group.
Nested duplicate patch JSON keys and trailing data are rejected by the domain.
Future schema changes require an explicit payload/protocol compatibility decision.

## States and persistence contracts

```text
received -> applying -> applied
                    -> waiting_predecessor -> applying
                    -> conflict            -> applying (explicit repair)
                    -> needs_attention     -> applying (explicit repair)

blocked_application -> queued -> sending -> delivered
                                      -> retry_waiting -> sending
                                      -> needs_attention -> sending (manual retry)
pending/sending -> revoked (current authorization removed)
```

Received means the inbox and blocked forwarding obligations are durable.
Applied means scoring effects and a matching ApplicationReceipt committed together.
Delivered means a matching remote acknowledgment proves durable acceptance;
it does not imply successful remote application. A conflict acknowledgment still
proves receipt, and its unresolved application state must remain visible.

ApplicationState.CanTransitionTo and ForwardState.CanTransitionTo define structural
transitions only. Their predicates are not locks, lease claims, retry controllers
or operator authorization. Persistence adapters must fence concurrent attempts,
enforce the three-attempt budget and require explicit repair for conflicts.

Acknowledgment.ValidateFor checks group identity, digest and supported receiver
state. Never complete a delivery based solely on HTTP 200. Cursor positions are
opaque within a subscription generation; received and applied watermarks differ.
Applied is contiguous and cannot pass a blocked predecessor. A feed page contains
whole groups; advancing reception must atomically store the complete page and
its forwarding obligations. Expired history requires an explicit snapshot state.

The ports describe separate recoverable transactions:

1. Acceptance commits inbox plus blocked routing obligations in service storage.
2. Scoring.Apply commits authorized effects plus receipt in scoring storage.
3. Completion.Complete commits application completion and forwarding release.

Repeat operations by origin/group identity and digest after a crash. There is
no cross-database transaction and no claim of global exactly-once execution.
Implementations must preserve authorization and revocation checks across races.

## Verification and remaining work

Tests cover combined roles, scope isolation, normalized integrity, payload tampering,
duplicate JSON, unsupported versions, version fencing structure, protected entities,
field names, transaction membership/dependencies, tombstones, null patches, limits,
state gates and acknowledgment identity binding. These are model tests, not
multi-node delivery tests.

Step 2 implements persistence schemas and installers; see [storage review](ARENA_SYNC_STORAGE.md). Step 3 implements field policy and local mutation capture; see
[local capture review](ARENA_SYNC_LOCAL_CAPTURE.md) for guarded activation limits. Step 4 adds authentication and strict transport parsing.
Later steps implement relay, cloud feed ordering, catch-up and scoped snapshots.
Peer storage schemas now exist, but this model review does not expose live peer APIs.
Active database installation and peer runtime wiring remain separate from model implementation.
