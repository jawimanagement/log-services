# Database startup and deployment

The database foundation uses pgx with a bounded pool, an application startup
gate, embedded service migrations and River's supported migration API.
Service SQL is compiled into the executable. A deployed installation needs
the executable, configuration, and a reachable PostgreSQL database.

## Local commands

From the repository root:

```sh
go build -trimpath -o bin/log-services ./cmd/log-services
./bin/log-services -env-file .env migrate
./bin/log-services -env-file .env check
./bin/log-services -env-file .env serve
```

The local service database is `log_services_local` on `127.0.0.1:5432`.
Its owner is `log_services_local_app`. Credentials are stored in the ignored
local `.env` with mode 0600.

The executable supplies database commands and a persistent management process.
`serve` calls `bootstrap.Initialize` before opening its management API. The
future delivery loop will use this same startup gate. Initialization reports starting and installing,
or degraded on failure. Its result includes the saved enabled/paused setting.
A new database defaults to disabled.

The `migrate` command returns its JSON report on stdout and structured
operational events on stderr. `check` verifies schema readiness without
changing schema or operator settings. Failed commands exit nonzero.

## Environment ownership

All settings use the `LOG_SERVICE_` prefix. Existing process environment
values take precedence over the optional `-env-file`. No environment file is
implicitly loaded from the working directory, so installation behavior is
independent of where a supervisor starts the executable.

Required settings are `LOG_SERVICE_DB_HOST`, `LOG_SERVICE_DB_NAME`,
`LOG_SERVICE_DB_USER` and either `LOG_SERVICE_DB_PASSWORD` or
`LOG_SERVICE_DB_PASSWORD_FILE`. Configuring both password sources is rejected.

Optional settings and defaults:

- `LOG_SERVICE_DB_PORT=5432`.
- `LOG_SERVICE_DB_SCHEMA=public`.
- `LOG_SERVICE_DB_SSLMODE=verify-full`. Local development explicitly selects `disable`.
- `LOG_SERVICE_DB_SSLROOTCERT` supplies a trusted CA certificate when needed.
- `LOG_SERVICE_DB_MAX_CONNECTIONS=3`, with no permanently idle pool connections.
- `LOG_SERVICE_DB_CONNECT_TIMEOUT_SECONDS=10`.
- `LOG_SERVICE_MIGRATION_TIMEOUT_SECONDS=120`, including lock acquisition.

A migration coordinator opens one temporary connection outside the runtime
pool. This prevents concurrent installers from deadlocking a small pool.
Connections close on completion or interruption.

Ansible can render role-specific values from shared inventory. Each application
receives its own environment file. Service settings can be shared by its
installation and future runtime role without sharing the scoring backend's
database credentials.

Use encrypted inventory, such as Ansible Vault, or your existing secret manager.
The service account needs database ownership/schema migration privileges.
Database and role creation are provisioning tasks performed with separate
administrative credentials.

## Startup migration guarantees

`Store.Prepare` acquires a schema-specific PostgreSQL advisory lock. Only one
installer changes that database/schema at a time. Lock acquisition respects
the startup timeout and cancellation.

Service migrations are ordered and checksummed. Their SQL, schema snapshot
and history entry commit in one transaction. Failed migrations roll back their
changes. An edited migration, incompatible history or a newer schema version
prevents readiness.

The runner installs River using `rivermigrate.Migrate` so River controls its
own transaction rules. River failure can occur after service migrations have
committed; rerunning initialization resumes at River without replaying completed
service migrations. River is pinned to a release compatible with Go 1.25.

After migration, verification compares all managed service columns, defaults,
constraints and indexes with the committed schema snapshot and checks River's
migration history and required tables.

## Missing objects and schema drift

The current initial migration is explicitly idempotent. If owned service
objects are missing, the runner restores tables, constraints and indexes in
a repair transaction. It verifies the result against the stored snapshot
before committing. An existing enabled/paused setting is preserved by the
initial-data insert's conflict handling.

Repair recreates schema structure. Data removed by a dropped table requires
recovery from a backup or reconciliation. Incompatible existing definitions,
or orphaned records that prevent restoring constraints, produce a failure
instead of replacing existing data. A service schema with existing tables and
no migration history is rejected until it has an explicit adoption procedure.

A damaged River queue with recorded migration history requires queue recovery.
The installer reports the missing River table and keeps readiness unavailable.
It does not reset River history or discard queued jobs.

When introducing future schema versions, add a new immutable migration and
update the supported repair definition. Never edit an already deployed SQL
migration or silently accept a schema snapshot from a different executable.

## Deployment with Ansible

`deploy/ansible/install.yml` installs the executable, renders an environment
file and runs migration plus readiness verification under the service account.
It expects these inventory variables:

- `log_services_binary_source`, the built executable on the controller.
- `log_services_environment`, a mapping of namespaced settings.

The sample `deploy/ansible/inventory-vars.example.yml` shows shared host/port
settings and a role-specific password from encrypted inventory. The environment
template escapes literal dollar signs so resolved credentials are not expanded
again by the environment-file parser.

The PostgreSQL role/database must be provisioned before this play runs.
Use the target OS and architecture when building the binary:

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o bin/log-services-linux-amd64 ./cmd/log-services
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -trimpath -o bin/log-services-darwin-arm64 ./cmd/log-services
```

The deployment play targets Debian/Linux hosts. macOS or WSL can run the same
commands with the binary built for their platform. Future supervisors can
inject the same environment settings directly and call the shared startup gate.
The installation play prepares the database foundation; the `serve` command
runs the management process described below.

## Verification

```sh
go test ./...
go vet ./...
LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test -race ./... -count=1
```

The integration suite requires local PostgreSQL and creates uniquely named
schemas inside the service database. Each schema is dropped after its test.
It checks fresh install, repeated install, concurrency with a one-connection
pool, missing-table repair, migration rollback and schema-drift rejection.

## Live management simulation

Set `LOG_SERVICE_HTTP_ADDRESS=127.0.0.1:3010` and a randomly generated
`LOG_SERVICE_API_TOKEN` of at least 32 characters. Supply the same token to the
scoring backend with `LOG_SERVICE_URL=http://127.0.0.1:3010`. These settings are
server-side only and can come from an Ansible vault-backed inventory or the
explicit local environment files. The endpoint currently requires both processes
to run on the same machine; remote management bindings are rejected.

```sh
go build -trimpath -o bin/log-services ./cmd/log-services
./bin/log-services -env-file .env serve
```

`serve` runs automatic migrations before accepting HTTP requests, commits an
initial heartbeat, then remains active until SIGINT/SIGTERM. Each process uses a
new worker ID. Heartbeats are persisted every five seconds. Shutdown stops HTTP
admission, drains accepted requests for up to five seconds, writes `stopping`
and closes the PostgreSQL pool. A supervisor should restart the process when it
exits unexpectedly. The existing Ansible installation play installs/verifies the
database foundation; it does not yet install or start a supervisor unit.

Private endpoints, both requiring `Authorization: Bearer <token>`:

- `GET /v1/status`: current durable control, this process's last committed
  heartbeat, sanitized destination summaries (up to 1,000), delivery counts and
  retry defaults. No database usernames/passwords, host settings or audit payloads
  are returned. Existing destination revisions keep their own retry policies.
- `PUT /v1/control`: exactly `{ "enabled": true | false }`, JSON only,
  maximum 1 KiB, with a verified 26-character `X-Actor-ID` supplied by the backend.
  Duplicate/unknown members, null values and trailing JSON are rejected.

The scoring backend owns user authentication, level-1 authorization and CSRF.
It proxies only these two fixed paths, with a six-second deadline, no redirects
and a 1 MiB response limit. Go requests have a five-second database deadline,
bounded body/header sizes and HTTP timeouts. Database configuration routes use longer
bounded deadlines described in [Database integrations](DATABASE_INTEGRATIONS.md).
Tokens never enter browser storage.

The application layer depends on a narrow management store; PostgreSQL implements
only control reads/writes, heartbeat reads/upserts and sanitized status snapshots.
The HTTP adapter validates transport input before invoking those use cases.
No new schema migration or shared scoring-entities release is needed for this phase.

Open **Configuration → Log Service** in Webadmin as a super administrator. The
page polls every five seconds while mounted, pauses polling in background tabs,
and marks only service queries stale after a control change. Connection failures
label cached values and disable writes until a fresh status response arrives.

The runtime now initializes and delivers database changes. Processing reports
`running` only when requested and the source/service runtime is available;
`paused` stops new execution. `degraded` includes a safe runtime reason. Destination
activation follows its consistent copy. See [Delivery and recovery](DELIVERY.md)
for source migrations, permissions, failure behavior and operational limits.
Control writes record `updated_by` and `updated_at` in the service database; they
are not scoring-entity changes and do not enter the scoring synchronization log.
If a response fails after a write commits, reloading status reveals the saved
preference; repeating a desired-state write is safe.

To test locally, enable and confirm, refresh or restart the process, verify the
saved preference, then pause and confirm. Stop the process to check the page's
disconnected state, then start it to check recovery. Initialize the local test destination before enabling processing.
