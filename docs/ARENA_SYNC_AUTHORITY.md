# Authority registry and new-record provisioning — checkpoint 9.3

Implemented for review on 2026-11-29. **Step 9 remains in progress and distributed
activation stays disabled.** No active database, service, environment file or package
release was changed. Decisions confirmed by the user on 2026-11-29 are listed below.

## Confirmed decisions

| Question | Decision |
| --- | --- |
| Shared catalog scope | Reserved fixed ID `00000000000000000000000000`, a separate stream like an event. |
| Arena without delegated execution | Execution defaults to the event's planning owner; delegation is a later fenced transfer. |
| New events | Only the shared catalog owner creates events and becomes their planning owner at epoch 1. |
| Registry distribution | Configured identically on every installation; a fingerprint is compared during identity verification. |

## Checklist

- [x] Domain model: catalog scope ID, catalog entity set, authority entries and canonical fingerprint.
- [x] Scoring metadata v5: `log_service_peer_authorities`, `log_service_peer_provision` and the `log_service_peer_bind` trigger.
- [x] Local inserts derive binding, version-0 ownership and local grants before the existing capture guard runs.
- [x] Incoming application provisions new records from the receiver's own registry, using the authenticated origin as writer.
- [x] Registry mismatch is a visible conflict, an absent registry needs attention, a missing parent waits.
- [x] Create-only management assignment of first planning owners (shared catalog or existing event).
- [x] Identity probe returns the responder's fingerprint; verification fails with `AUTHORITY_REGISTRY_MISMATCH` when they differ.
- [x] Super-admin/CSRF v2 proxies, Swagger and an **Ownership** tab; drafts offer and default to the shared catalog scope.
- [x] Added the missing `category.code` field to the ownership policy (found by a real-schema check).
- [ ] Baseline ownership for existing records, fenced transfer/arena delegation, activation (next checkpoints).
- [ ] Browser layout check of the Ownership tab (desktop/phone, light/dark) — not performed in this checkpoint.

## How provisioning works

```text
INSERT (local)  -> log_service_peer_bind -> log_service_peer_provision(kind,id,row,local node)
                -> log_service_peer_capture (unchanged owner/epoch/audit checks) -> sealed group
apply (remote)  -> provision(kind,id,merged change fields,origin node) -> existing owner/version checks
```

The function runs only when the record has no binding and no physical row. It derives:

| Record | Scope | Arena |
| --- | --- | --- |
| athletes, category, age_group, weight_class, weight | shared catalog | 0 |
| events | the new event itself (writer must be the catalog owner; derives planning authority) | 0 |
| contingent, participant_team, draw, match_schedule | `events_id` | match_schedule: its arena; others 0 |
| participant, weight_verification | parent participant_team binding | 0 |
| weight_verification_calls | parent weight_verification binding | 0 |
| match_schedule_calls, scores, final_score, winner | parent match_schedule binding | the match's arena |

Scopes come from the field policy. Planning uses the scope's registry entry. Execution
uses an explicit `(event, execution, arena)` entry when present, otherwise the planning
owner and epoch. Grants are created only for the local node. The payload never names
an owner: a receiver whose registry differs derives a different owner and the existing
ownership check reports `AUTHORITY_CONFLICT`.

| Condition | SQLSTATE | Incoming state / code |
| --- | --- | --- |
| Parent record not yet bound (other stream behind) | 23503 | Waiting `MISSING_DEPENDENCY` |
| Registry lacks the scope's planning owner | 42704 | Needs attention `AUTHORITY_NOT_PROVISIONED` |
| Existing row without binding (needs baseline) | 55000 | Waiting `MISSING_OWNERSHIP` (unchanged behaviour) |
| Non-catalog owner creates an event, event mismatch, no arena for execution | 42501 | Conflict `AUTHORITY_CONFLICT` |

Locally these errors roll back the business write; the backend already maps 42501 to
`WRITE_AUTHORITY_DENIED`.

## Management API

| Browser path (under /v2) | Private path | Behaviour |
| --- | --- | --- |
| GET /log/service/peers/authorities | GET /v1/peers/authorities | Registry rows, up to 200 events with planning owner, fingerprint. No query/body. |
| POST /log/service/peers/authorities | POST /v1/peers/authorities | `{scope_id, owner_node_id}`; first planning owner at epoch 1. |

Assignment requires the owner to be this installation or a configured, unrevoked peer,
the event to exist locally, and no existing record ownership with another owner. A second
assignment returns `409 AUTHORITY_ALREADY_ASSIGNED`. Execution delegation is not offered.
The assigning user is kept on the registry row (`assigned_by`) in the same scoring
transaction; it is not returned by reads. The management audit ledger lives in the
service database, so it is not used for this scoring-side write.

The fingerprint is SHA-256 over sorted configured rows; derived event rows are excluded
because they appear while event creations propagate. An empty fingerprint means the
registry is unavailable; verification passes only if both sides match (or both are
unavailable). A stored verification is a point-in-time result; activation must recheck.

## Operator workflow

1. Upgrade scoring metadata to v5 (installs automatically when the incoming-application role starts).
2. On **every** installation, open Configuration → Log Service → Peer synchronization → Ownership
   and assign the same shared catalog owner, then the same planning owner for each existing event.
3. Compare fingerprints (or re-run **Verify recipient identity** on each peer).
4. Keep the shared catalog selected in every peer draft; event records reference its rows.

New events created on the catalog owner stay local until added to peer selections with a baseline.

## Limits carried forward

- Unassigned-arena (`arena` 0/null) schedules cannot be created while guards are on, because
  insert deltas include execution fields. Draw initialization without an arena is Step 9 work.
- A planning node can create matches only while it also owns that arena's execution; once an
  arena is delegated, stable topology is enforced. Delegation needs the fenced transfer.
- Existing data needs baseline ownership before activation; provisioning never binds existing rows.
- Registry edits through SQL are trusted like other ownership metadata (the DBA remains trusted).

## Files

| File | Responsibility |
| --- | --- |
| internal/domain/peersync/registry.go | Catalog scope, authority validation, fingerprint. |
| internal/infrastructure/postgres/peer_scoring/0005_authority_registry.sql | Registry, provisioning function, bind trigger, `category.code` policy. |
| internal/infrastructure/postgres/peer_apply_units.go | Incoming provisioning before ownership checks. |
| internal/infrastructure/postgres/peer_authorities.go | Scoring-side registry adapter (read, fingerprint, create-only assign). |
| internal/application/peerconfig/authority.go | Use cases, owner validation, fingerprint comparison helper. |
| cmd/log-services/identity.go | Adds the fingerprint to the identity probe reply. |
| webadmin/server/src/shared/v2/peer-configuration.ts | Registry DTOs and strict assignment schema. |
| webadmin/src/presentation/v2/PeerAuthorityRegistry.tsx | Ownership tab with confirmed assignment. |

## Verification (2026-11-29)

- Go: full `-race` suite with local PostgreSQL/HTTP fixtures and `go vet` passed. New tests cover local
  provisioning, non-owner rejection, end-to-end writer → receiver application, mismatched/absent
  registries with no partial commit, create-only assignment, fingerprint canonicalization and
  probe comparison.
- Backend: all 23 v2 tests passed with `V2_TEST_PEER_METADATA=1`, including a new real-schema test that
  creates athletes, category, event and contingent through the production repository with v1–v5 installed,
  asserts every business column has a policy scope, and the existing Finish projection on v5.
  Backend build/typecheck passed.
- Frontend: 57 tests, typecheck, build (existing chunk-size warning) and focused lint passed.
- Not done: browser layout check of the new tab.
