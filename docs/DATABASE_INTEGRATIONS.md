# Database integrations

Operators can add and revise PostgreSQL destinations from **Configuration →
Log Service**. Configuration and connection testing work against real databases.
Delivery, initial copying and source-log acknowledgement are implemented; see
[Delivery and recovery](DELIVERY.md).

## Operator flow

1. Choose **Add database**, or **Actions → Edit configuration** on a saved row.
2. Enter a name, host/IP, port, database, username and password. Editing can keep
   the saved password without returning it to the browser.
3. Select supported source tables and a retry policy. Defaults are three total
   attempts, five seconds initial delay and 300 seconds maximum delay.
4. Choose **Test connection**. The service verifies the connection, the selected
   tables' column names/types/nullability/primary keys, schema usage and table
   SELECT/INSERT/UPDATE/DELETE grants. Read-only sessions and row-level-security
   destinations are rejected. Testing does not insert, update or delete target rows.
5. **Save integration** becomes available after a passed test. Confirm its popover.
   Editing any field clears that proof. Tests expire after ten minutes.

The saved integration is disabled and its bootstrap state is `required`.
A test confirms configuration readiness; choose **Initialize and enable** to
establish the snapshot/capture baseline. Every edit resets this bootstrap state.
Existing revisions and their delivery references remain intact.

The local test destination is `scoring_local_sync`, owned by `scoring_sync_app`.
It was copied from `scoring_local` for this test, with one event and 183 teams.
The example initially selected `category`, `events` and `weight`; operators can
change these selections through the form. It uses three attempts.
Its private local connection details are in ignored `.env.integration.local`.
The snapshot is test data; it is not marked as a completed synchronization bootstrap.

## Configuration ownership

The service process receives:

```dotenv
LOG_SERVICE_SOURCE_ID=01JAAAAAAAAAAAAAAAAAAAAAAA
LOG_SERVICE_SOURCE_DB_HOST=127.0.0.1
LOG_SERVICE_SOURCE_DB_PORT=5432
LOG_SERVICE_SOURCE_DB_NAME=scoring_local
LOG_SERVICE_SOURCE_DB_USER=scoring_local_app
LOG_SERVICE_SOURCE_DB_PASSWORD=replace-from-secret-store
LOG_SERVICE_SOURCE_DB_SCHEMA=public
LOG_SERVICE_SOURCE_DB_SSLMODE=disable
LOG_SERVICE_SOURCE_DB_CONNECT_TIMEOUT_SECONDS=5
LOG_SERVICE_ENCRYPTION_KEY=replace-with-base64-encoded-32-byte-key
```

Generate the source ID once per scoring installation. Keep it stable across
restarts, and use a different identity when changing to another scoring database.
`LOG_SERVICE_SOURCE_DB_PASSWORD_FILE` can replace the password variable, as with
the service database. Source catalog reads use a separate lazy one-connection,
read-only pool; they never migrate or change the scoring database.

Generate the encryption key once, for example with `openssl rand -base64 32`,
and retain it in protected configuration or Ansible Vault. Back it up separately
from the encrypted service database. Changing/removing it makes old revisions
unreadable. Key replacement requires a dedicated decrypt/re-encrypt migration of
all retained revisions; automatic key rotation is not implemented. The key is
separate from the management bearer token and never goes to the backend or UI.

The source catalog currently exposes 17 supported business tables. Logs, login
sessions, users, roles, migration tables and service infrastructure are excluded.
Credential/identity synchronization needs a separate policy before adding those
entities. A destination cannot be the configured source or service database.
The same PostgreSQL server may host a different destination database.

## Architecture and examples

`internal/application/integrations` owns settings validation, test fingerprints,
expiring proofs and revision orchestration. It depends only on narrow `Store`,
`Catalog`, `Probe` and `Secrets` interfaces. For example, `Save` validates settings,
resolves a retained password inside the service, encrypts it for a new revision,
and calls `Store.SaveIntegration` once.

`internal/infrastructure/postgres/integrations.go` implements source registration,
active-revision reads, test records and transactional saves. A save locks the
current destination, verifies its base revision, consumes one matching successful
unexpired/unused proof, inserts the revision and table selections, switches the
current revision and resets bootstrap state in a single transaction. Any failure
rolls back proof consumption. Competing edits return `REVISION_CHANGED`.

`internal/infrastructure/postgres/catalog.go` reads source metadata and probes
destinations. At most two connection tests run concurrently; source and service
pool sizes stay bounded. All queries use parameters or trusted catalog identifiers.
Catalog/probe errors are sanitized before recording or returning them.

`internal/infrastructure/secrets` uses AES-256-GCM with library-generated random
nonces. Ciphertext has an envelope version and is authenticated against the
immutable revision ID and field purpose. Test fingerprints use an independently
purpose-derived HMAC key and canonical settings, including the source identity,
base revision, password, selected source column contracts and retry configuration. No plaintext password
or unkeyed password digest is persisted.

`internal/presentation/httpapi/integrations.go` owns bounded, strict JSON and HTTP
mapping. It rejects duplicate member names, unknown fields, extra JSON documents,
invalid administrator identities and bodies above 32 KiB. Integration requests
have a 20-second deadline; the backend allows 25 seconds and the UI 30 seconds.
The existing backend session, super-admin and CSRF checks protect all UI writes.

Private routes require the backend-only bearer token:

| Go route | Scoring backend route | Purpose |
| --- | --- | --- |
| GET `/v1/databases/tables` | GET `/v2/log/service/databases/tables` | Source catalog |
| GET `/v1/databases/:id` | GET `/v2/log/service/databases/:id` | Current revision without password |
| POST `/v1/databases/test` | POST `/v2/log/service/databases/test` | Test exact settings |
| POST `/v1/databases` | POST `/v2/log/service/databases` | Create a destination or a new revision |

Both POST requests contain these fields; saving additionally includes `test_id`
from a passed test. Editing includes `id` and `base_revision_id`, with either a
replacement password or `use_stored_password: true`.

```json
{
  "name": "Scoring copy",
  "host": "127.0.0.1",
  "port": 5432,
  "database_name": "scoring_local_sync",
  "username": "scoring_sync_app",
  "password": "submitted-only-when-required",
  "use_stored_password": false,
  "tls_mode": "disable",
  "connect_timeout_secs": 5,
  "tables": ["category", "events", "weight"],
  "max_attempts": 3,
  "initial_delay_secs": 5,
  "max_delay_secs": 300
}
```

The same routes are documented in v2 Swagger. HTTP 200 with `passed: false` is a
recorded failed connection test, not permission to save. HTTP 409 means the proof
is invalid/expired/used or a revision changed. HTTP 429 asks the operator to retry
a busy connection test. Requests never automatically retry configuration writes.
If a response is lost after a save, refresh the list; a consumed proof prevents a
second destination being created by replaying that same request.

The frontend keeps query adapters under `src/infrastructure/api/v2/log-service.ts`,
contracts in `src/application/v2/log-service.ts`, and the list/form in separate
presentation components. TanStack reads use the `log_service` prefix. Successful
writes invalidate that prefix. Password-bearing input is not stored in mutation
variables, browser storage or query results. Forms are destroyed when closed.

## Remaining concerns

- [x] Implement consistent bootstrap/capture, delivery, source acknowledgement and retries.
- [x] Add guarded initialization/activation and whole-transaction manual retries.
- [x] Enforce foreign-key dependency ordering during delivery. Connection tests compare
  columns and grants; they do not execute triggers or prove all row constraints,
  enum labels and foreign-key relationships are identical.
- Support explicit destination CA configuration if system trust roots are insufficient.
- Add key migration, old test/heartbeat retention and operator attribution per revision.
- Consider preserving a completed baseline for changes limited to names/retry policy.
- No shared scoring entity or SQL schema changed for configuration: this uses the
  previously migrated service tables, so no scoring package publication is required.

## Verification

The Go race suite covers encrypted credential round trips/tampering, strict JSON,
changed/expired/failed/reused connection proofs, transaction rollback, immutable
revision history and saved-password edits against isolated service schemas.
Go vet passes. Both applications build, the frontend targeted lint passes, all
54 frontend tests and 13 targeted backend service/Swagger tests pass.

Local end-to-end checks verified the source database is rejected as a destination,
an unreachable target is rejected, edited settings require a new test, and the
UI can test and save an edited revision with a retained password. After restart,
the current saved revision and selected tables remain intact and the retained
encrypted password passes a fresh connection test. The latest operator edits
were preserved. The existing full-backend-suite issues remain tracked in the
backend TODOS file; they are unrelated to these integration checks.
