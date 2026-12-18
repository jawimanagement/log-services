# Arena synchronization — deployment and operations (Step 11)

Audience: operators deploying and running arena, centralized and cloud installations.
Synchronization is **disabled by default**: starting roles enables nothing until the confirmed steps in
[activation](ARENA_SYNC_ACTIVATION.md) are performed on every installation.

## Roles per installation

| Installation | Listener | Apply | Forward | Pull | Cloud | Snapshot | Transport |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Arena (A1, A2 …) | on | on | on | – | – | – | LAN TLS, or `ALLOW_HTTP` on an isolated LAN |
| Centralized (C1, C2) | on | on | on | on* | – | on* | LAN TLS; outbound HTTPS to cloud |
| Arena + centralized (one box) | on | on | on | on* | – | on* | as centralized |
| Cloud | on | on | – | – | on | on | public TLS only |

\* only when a cloud relay exists. Presets are in [inventory-vars.example.yml](../deploy/ansible/inventory-vars.example.yml).
`install.yml` rejects invalid combinations before deploying (verified with an Ansible harness):

- any peer role needs `LOG_SERVICE_SOURCE_ID`, `LOG_SERVICE_ENCRYPTION_KEY` and the source database settings;
- snapshots need application plus cloud or pull; cloud needs the listener and application;
- a non-loopback listener needs TLS or explicit `LOG_SERVICE_PEER_ALLOW_HTTP` (never for cloud);
- TLS certificate and key are configured together.

Plain HTTP exposes payloads and bearer tokens to the network. Use it only on an isolated event LAN.

## First installation (every node)

1. Deploy the backend/UI and Log Service as usual (`install.yml`), with the role preset above.
2. Install scoring metadata v5. It installs automatically when the application role starts if the runtime
   source user owns the business tables; otherwise run once with an owner env file:
   `log-services -env-file /etc/log-services/owner.env install-peer-metadata`
   (output `{"peer_metadata_version":5,"guards_enabled":false}`; repeatable).
3. Create the **same operator accounts (identical user and role IDs)** on every installation. Accounts and roles
   are not synchronized and peer data never creates them; records stamped `created_by`/`updated_by` (draws,
   schedules, scores) cannot apply where the account is missing (`MISSING_OPERATOR_ACCOUNT`).
4. Configuration → Log Service → Peer synchronization: **Configure this node** (name, responsibilities).
5. Add peer drafts (endpoint = the other node's listener root, the shared catalog plus complete events,
   permitted original nodes). Exchange incoming credentials; save the received token; **Verify recipient identity**.
6. Ownership tab, identically on every node: shared catalog owner, then planning owner per existing event.
7. Start every node from the **same data** (for example a database copy taken before peer mode), then
   **Adopt records** (catalog first, then events) and **Enable peer mode**.
8. **Activate** each peer. For a cloud pair, activate the centralized subscriber on the cloud first, then
   activate the cloud peer on the centralized node with the generation the cloud reported.
9. **Enable processing** (Log Service → Processing) on every installation. It is paused on a new installation;
   capture, forwarding and application only run while it is enabled.
10. Delegate arenas when arena nodes are ready: Ownership → event → **Arenas** → **Transfer** on the current
   owner first, then on every other node with its fence sequence ([delegation](ARENA_SYNC_DELEGATION.md)).

Fingerprints: the Ownership tab shows the registry fingerprint. It must match on every node; identity
verification and activation refuse mismatches.

## Upgrades

1. Back up the scoring and service databases together (see below).
2. Deploy the new executable; `migrate` applies service migrations (currently through 0010) and is repeatable.
3. Scoring metadata upgrades (currently v5) install when the application role starts or with
   `install-peer-metadata`. History is checksummed; drift or unknown versions block startup instead of
   silently continuing. Roll back only to an executable that knows every installed version.
4. Upgrade peers together: protocol limits and wire fields must match (v5 adds the identity
   `authority_fingerprint`, 4 096 changes and 4 MiB per group, 8 MiB feed pages).

### Business migrations (scoring-entities / Prisma)

Prisma diffs do not know `log_service_peer_*` objects and would propose dropping them. The backend refuses:
`npm run pg:migrate` runs `scripts/check-service-objects.cjs` first, and generated diffs can be checked with
`npm run pg:migrate:diff | node scripts/check-service-objects.cjs -`. Remove any flagged statement.
A new business column on a guarded table also needs a field-policy migration in log-services: guarded writes
fail closed on unknown columns, and the v2 real-schema test reports uncovered columns.

## Credential and key rotation

- **Incoming credentials** expire after 90 days. Pause the peer, **Issue incoming credential** (replaces the
  previous one), transfer it securely, save it in the other node's draft (new revision), verify, re-activate.
  The activation creates a new route revision for the new credential; frozen deliveries keep their history.
- **Encryption key** (`LOG_SERVICE_ENCRYPTION_KEY`) cannot be rotated in place: stored outbound tokens are bound
  to it. To change it, pause peers, deploy the new key, re-enter each outbound token (new draft revision),
  verify and re-activate. Never lose the key without this procedure: outbound tokens become unreadable.
- **Source identity** (`LOG_SERVICE_SOURCE_ID`) is permanent. Peer mode refuses a scoring database that belongs
  to another node identity.

## Backup, restore and rejoin

Back up each installation's scoring database and service database **at the same point** (stop the Log Service
briefly, or snapshot both while it is paused). They form one unit: inbox, receipts and forwarding obligations in
the service database correspond to applied receipts and streams in the scoring database.

| Situation | Procedure |
| --- | --- |
| Restart / crash | Nothing to do. Acceptance, application and forwarding reconcile from durable receipts. |
| Restore both databases of one node from the same backup | Start the service. Peers resend unacknowledged groups; receipts deduplicate. Groups this node originated after the backup are lost unless peers already applied them; check the incoming queue for conflicts. |
| Centralized node lost, cloud available | Fresh install with the same source ID, configure, activate the cloud pull: its new generation requires a baseline snapshot that merges ownership without deleting other owners' records. |
| Arena node lost | Restore its last backup pair. A fresh arena database cannot yet be baselined over the LAN (snapshots use cloud subscriptions); copying another node's scoring database also copies that node's identity and grants and needs reviewed recovery. Transfer its arenas back to the centralized node first if it stays offline. |
| Conflicts after restore | Inspect Replication progress → incoming queue. Repair the cause through ownership/registry workflows, then confirm retry. Never edit ownership rows by hand. |

## Cloud view

The cloud applies every subscribed complete-event stream and forwards nothing over LAN. Its UI shows replicated
data; writes on the cloud are rejected unless the cloud owns the scope (it should not). Cloud-originated
operational commands remain deferred. Open screens on every node refresh after incoming changes through the
backend change stream (Step 10).

## Operator signals

| Code | Meaning / action |
| --- | --- |
| `AUTHORITY_REGISTRY_MISMATCH` | Registries differ between nodes; assign/transfer identically, then verify again. |
| `AUTHORITY_NOT_PROVISIONED` (incoming) | This node lacks the planning owner for a scope; assign it, then retry. |
| `AUTHORITY_CONFLICT` (incoming) | Owner/epoch differs (stale group after a transfer, or mismatched registry). |
| `MISSING_OWNERSHIP` / `MISSING_DEPENDENCY` (waiting) | Baseline or parent record not yet present; resolves when it arrives. |
| `MISSING_OPERATOR_ACCOUNT` (waiting) | A `created_by`/`updated_by` account does not exist here. It never arrives by itself: create the same account (same ID) on this installation, then the group applies on the next attempt. |
| `SYNC_TRANSACTION_TOO_LARGE` (UI) | More than 4 096 record changes in one action; select fewer pools/records. |
| `SYNC_OWNER_NOT_ASSIGNED` (UI) | Event or catalog has no planning owner yet. |
| `WRITE_AUTHORITY_DENIED` (UI) | This node does not own these fields (another node or arena owns them). |
| `FENCE_NOT_REACHED` | This node has not applied the previous arena owner's changes up to the fence yet. |
