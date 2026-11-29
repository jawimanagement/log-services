# Confirmed activation — checkpoint 9.4

Implemented 2026-11-29 after the user asked to finish the log-service integration.
It builds on [checkpoint 9.3](ARENA_SYNC_AUTHORITY.md). Activation is now possible
through confirmed operator actions; nothing turns on implicitly, and no active
database, service or environment was changed.

## Checklist

- [x] Adopt existing records per scope (shared catalog or event) using the 9.3 derivation, in bounded batches.
- [x] Report records without owners per table; refuse peer mode while any remain.
- [x] Enable peer mode (scoring source guards) with node identity, catalog owner and actor provenance checks.
- [x] Activate a verified peer: fresh identity/registry probe, then route, inbound grant and cloud feed revisions.
- [x] Reuse unchanged enabled revisions on reactivation; replace changed ones without touching frozen history.
- [x] Cloud: a cloud node creates a subscription generation for a centralized peer; a centralized node creates
      a pull for a cloud peer from the operator-entered generation. Both start behind a baseline snapshot gate.
- [x] Super-admin/CSRF v2 proxies, Swagger, peer mode panel and Activate dialog.
- [ ] Fenced arena delegation/transfer and unassigned-arena assignment (next checkpoint).
- [ ] Browser layout check of the new controls.

## Operator sequence (every installation)

1. Configure this node and add peer drafts with the shared catalog plus events (checkpoint 9.1).
2. Ownership tab: assign the shared catalog owner and each event's planning owner (same on every node).
3. Ownership tab: **Adopt records** for the shared catalog, then each event. Installations that start from
   the same data (for example a database copy) derive identical bindings and version-0 fences.
4. **Enable peer mode** once no records are left without owners.
5. Exchange credentials, **Verify recipient identity**, then **Activate** each peer.
6. Run the service with the forwarding/application (and, for cloud, pull/cloud/snapshot) roles enabled.

New installations that cannot start from identical data join through a cloud subscription: its first
generation requires a baseline snapshot, which merges ownership without deleting other owners' records.

## Rules and safety

| Action | Preconditions | Effect |
| --- | --- | --- |
| Adopt | Scope has a planning owner; parents adopted first (catalog, then event) | Bindings, version-0 ownership, local grants; 2 000 rows per transaction, up to 200 000 per request |
| Enable peer mode | Metadata v5, catalog owner, zero unbound rows, local control absent or same node ID | `local_control.enabled=true`, `enabled_by`, `enabled_at` |
| Activate | Paused, unrevoked, verified current revision; outbound + current incoming credential; catalog in scope; planning owner for every selected event; local peer mode; live probe passes | Route + grant revisions, optional subscription/pull, peer enabled, `peer_activated` audit |

Adoption binds unassigned-arena schedules with planning ownership only; their execution waits for the arena
assignment workflow. Enabling cannot be undone from the UI: writes made while guards were off would not be
captured. Pausing a peer stops traffic but keeps routes, grants and stored work; reactivating the unchanged
revision reuses them. A changed revision disables the earlier route/grant; obligations frozen on it keep
their history and need attention rather than silently moving to the new destination.

Cloud conventions: the subscription ID is the subscriber's node ID. Changing a peer's scopes on the cloud
node revokes the old generation and creates the next one (baseline required). A centralized node cannot reuse
a generation it already pulled.

## API

| Browser path (under /v2) | Private path | Body |
| --- | --- | --- |
| GET /log/service/peers/mode | GET /v1/peers/mode | none |
| POST /log/service/peers/mode/adopt | POST /v1/peers/mode/adopt | `{scope_id, confirmed:true}` |
| POST /log/service/peers/mode/enable | POST /v1/peers/mode/enable | `{confirmed:true}` |
| POST /log/service/peers/:id/activate | POST /v1/peers/:id/activate | `{revision_id, cloud_generation|null, confirmed:true}` |

`activation_ready` in `GET /v1/peers` is now computed from installation-wide prerequisites (registry, catalog
owner, unbound records, peer mode, catalog scope in drafts); each activation rechecks its own peer.

## Files

| File | Responsibility |
| --- | --- |
| peer_scoring/0005_authority_registry.sql | `log_service_peer_provision_row`, `log_service_peer_adopt_scope`, enable provenance. |
| internal/infrastructure/postgres/peer_authorities.go | Peer mode status, batched adoption, enable. |
| internal/application/peerconfig/activation.go | Activation prerequisites and live re-verification. |
| internal/infrastructure/postgres/peer_activation.go | Atomic route/grant/subscription/pull activation. |
| webadmin/src/presentation/v2/PeerActivationDialog.tsx | Confirmed activation with optional cloud generation. |
| webadmin/src/presentation/v2/PeerAuthorityRegistry.tsx | Peer mode panel, adoption and enable actions. |

## Verification (2026-11-29)

- Go integration: adoption in dependency order, unassigned-arena planning-only binding, refusal paths,
  enable/re-enable, owner edits after enabling, identical ownership from two independent adoptions; activation
  refusal paths (credentials, catalog scope, peer mode, registry mismatch, repeat), route/grant/subscription
  creation, unchanged reactivation reuse, pull creation with baseline gate and audit count.
- Backend 24/24 v2 tests (peer metadata enabled), frontend 58 tests, typecheck, build and lint passed.
- Full Go race/vet results are recorded in the plan.
