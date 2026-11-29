# Multi-node acceptance and resources — Step 12

Run 2026-11-29 on a local PostgreSQL 16 (macOS, Apple silicon). Evidence for operator acceptance; final
acceptance on the target hardware remains the operator's decision.

## How to run

```sh
LOG_SERVICE_ACCEPTANCE=1 LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" \
  go test ./cmd/log-services -run TestMultiNodeAcceptance -count=1 -v -timeout 20m
```

`cmd/log-services/acceptance_test.go` builds the real executable and starts five `serve` processes: arenas A1
and A2, centralized C1 and C2, and a cloud relay. Each has its own service schema and its own scoring schema,
built from the real webadmin business migrations. Everything is configured through the private management API
only: node metadata, peer drafts, credential exchange, authority registry, peer mode, activation and the fenced
arena transfer. C1 and C2 have no direct route. Disposable schemas are dropped afterwards.

## Results

| Scenario | Result |
| --- | --- |
| Configure and activate the whole topology via management API (LAN routes, cloud subscriptions gen 1, centralized pulls) | Passed |
| C1 planning data (event, catalog, contingent, teams, match) → A1/A2 over LAN and → cloud → C2, including both cloud snapshot baselines | 7.3 s |
| Fenced transfer of arena 1 from C1 to A1 on all five nodes; former owner's execution write refused (42501) | Passed |
| A1 execution write (score) → C1 → A2, and → cloud → C2 | 10.0 s |
| A2 offline while C1 commits 200 guarded transactions (0.4 s); restart and catch-up | 22.2 s to apply all 200 |
| Management API during catch-up | p50 2 ms, max 91 ms (110 probes) |
| C1 killed and restarted; next write delivered; no duplicates or loss on any node | Passed |
| Memory (RSS after the run) | 22.5–23.9 MiB per process, 116 MiB for five |
| PostgreSQL connections | 39 for five processes (7.8 per process) |

Against the shared 3 GB target this leaves ample headroom; concurrency stays one outbound request at a time per
process.

## Defects found and fixed by this acceptance

| Defect | Fix |
| --- | --- |
| A fresh node with the listener enabled refused to start ("configure a local peer node") but can only be configured while running | Listener starts and answers `503 NODE_NOT_CONFIGURED` until the node is configured (rechecked every 2 s). |
| Same deadlock for the cloud role | Startup warns instead of exiting; configure the node with the cloud capability. |
| Delivery runtime lease keyed to the whole database: co-hosted service schemas blocked each other | Lease keyed by database **and** schema, like every other runtime lock. |
| Forwarding processed one delivery per second per node across all peers (a 200-group backlog took > 10 min) | Each tick drains ready deliveries sequentially for up to ~900 ms (max 200); still one request at a time. |
| Runtime errors masked to a generic sentence, hiding readiness causes | Fixed readiness messages are shown; other errors show only their type, never their text. |
| A fresh centralized node could not activate events it does not have yet | Events absent locally may be selected; owners are verified when the data arrives. |
| C2 could not name C1 (no direct route) as catalog owner | Owners may be relayed origins of configured peers. |

## Coverage map for the remaining Step 12 items

| Item | Evidence |
| --- | --- |
| Outages, duplicates, restart recovery | This acceptance (A2 outage, C1 restart, count checks). |
| Partial failures, rollback, crash between commits | Go integration suites (apply/forward/cloud/snapshot recovery tests). |
| Schema mismatch | Installer drift/checksum tests; receiver `SCHEMA_INCOMPATIBLE`/policy coverage tests. |
| Ownership fencing and conflicting versions | This acceptance (transfer + refused stale owner); provisioning/transfer/apply tests. |
| Snapshot/cursor recovery | This acceptance (generation-1 baselines); Step 8 snapshot/retention integration tests. |
| Scoring API responsiveness | Management API measured here. The backend's audited write path was not load-tested; note the scoring-owned `log_service_capture_change` `id::text` lookups (sequential scans) recorded in the backend TODOs. |

## Browser and HTTP-route checks (2026-11-29)

Run against a disposable stack (log-services, backend v2 on :3901, Vite on :5174) with temporary scoring and
service schemas; the active local database and the developer's own server were not touched. Playwright with
Chromium (installed into the scratchpad and the Playwright user cache, not into project dependencies):

- 14/14 UI checks: sign in, configure node, Ownership tab (registry, fingerprint, peer mode), assign catalog and
  event owners, adopt records, enable peer mode, Arenas dialog, peer draft defaults to the shared catalog, the
  workspace opens `/v2/changes/stream`, an incoming-change notice refetches the open events list, clean console,
  390 px dark phone layout without horizontal page scroll on Ownership and Replication progress.
- Fixed during the check: deprecated `maskClosable` on the Log Service database dialog, a theme-less static confirm
  in the Arenas dialog, a timestamp tag overflowing on phones, and an empty owner select now explains what to do.
- 7/7 real HTTP routes with peer mode enabled (cookie session + CSRF): CRUD for catalog/contingent/teams/athletes/
  participants, save draw group (unassigned-arena schedules), schedule generation preview and confirmation (arenas
  assigned and rebound), Start and Finish (winner projected into the next bracket corner). Verified in the database:
  every match bound, 36 captured groups, no unbound rows.

## Remaining limits

- Single machine and loopback networking; real LAN latency, TLS and Wi-Fi loss were not measured.
- The five-process run uses SQL audited writes; the real UI/HTTP routes were verified separately on one node.
- Arena nodes cannot be re-baselined over the LAN (snapshots use cloud subscriptions).
- Filtered (per-arena) streams, cloud-originated commands and partition-time automatic transfer stay deferred.
