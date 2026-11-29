# Arena delegation and unassigned schedules — checkpoint 9.5

Implemented 2026-11-29. Builds on [activation](ARENA_SYNC_ACTIVATION.md). No active database,
service or environment was changed.

## Checklist

- [x] Fenced transfer of one event arena's execution to another node (or back) at epoch + 1.
- [x] Fence sequence: the current owner records its stream position; others transfer only after applying up to it.
- [x] Unassigned draw schedules (arena NULL) can be created and updated while guards are enabled.
- [x] Pending, never-called/scored schedules can be assigned or moved between arenas the planning owner executes;
      receivers rebind identically before validation.
- [x] Stable topology: no schedule moves into, out of, or is created in a delegated arena by the planning node.
- [x] Fixed: guarded updates of NULL-arena schedules always failed (`NULL IS DISTINCT FROM 0`).
- [x] Fixed: the scoring metadata installer merged all historic snapshots, so any migration that dropped an object
      reported drift. Each version is now decoded into a fresh snapshot.
- [x] Arena execution dialog (per event, from the Ownership tab), v2 proxy and Swagger.
- [ ] Automatic transfer during network partitions (deferred by design).

## Rules

**Arena 0 = not delegated.** Its execution belongs to the event planning owner, like any arena without an
explicit execution entry. The protocol now accepts execution changes with arena 0 (previously rejected), and the
ownership table no longer forbids arena-0 execution rows. Transfers require arena ≥ 1, so arena 0 never leaves
the planning owner.

**Transfer procedure** (`POST /v1/peers/authorities/execution`):

1. On the current execution owner: `{event_id, arena, owner_node_id, expected_epoch, fence_sequence:null}`.
   Refused while local changes for the event are still uncaptured. Its grants are removed immediately; the
   response contains `fence_sequence` (its stream position for the event).
2. On every other installation, including the new owner: the same request with that `fence_sequence`. Refused
   until this node applied the old owner's stream up to the fence (`FENCE_NOT_REACHED`).
3. The registry row `(event, execution, arena)` becomes `configured`, so fingerprints match again only when
   every installation transferred. Activation and identity verification report mismatches meanwhile.

Effects: execution ownership rows of that arena get the new owner and epoch (versions are kept); local grants are
replaced. Groups the old owner made at the old epoch and that arrive later are `AUTHORITY_CONFLICT`, never
applied. `expected_epoch` makes a repeated request fail with `EPOCH_CHANGED`.

**Arena reassignment** (local trigger `log_service_peer_arena`, receiver `log_service_peer_reassign_arena`):
allowed only for the planning owner, only for `pending` schedules without calls/scores/final scores/winners,
and only when both the current and target arena execute under that same node. Binding, planning and execution
ownership move together; execution takes the target arena's epoch.

## Verification (2026-11-29)

- Transfer: fence required off-owner, owner transfer and epoch, repeated transfer refused, fenced owner cannot
  execute, planning node cannot create in a delegated arena, fence-not-reached refusal, new owner executes and
  creates scores at epoch 2, planning node applies them, registries match afterwards.
- Reassignment: NULL → 2 → 3 on writer and receiver with identical bindings; delegated target refused; running
  schedule refused; refused moves leave bindings unchanged.
- Real schema (backend): NULL-arena schedule created under the guard and assigned through the production repository.
- Private route test: exact confirmed bodies, declared nullable fields (`fence_sequence`, `cloud_generation`).
- Full Go race suite + vet, 24 backend v2 tests, 58 frontend tests, builds and lint passed.
