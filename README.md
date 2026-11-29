# Log Services

Independent Go service foundation for delivering incoming scoring changes to
configured PostgreSQL databases.

The executable installs its service schema, provides configuration endpoints,
initializes PostgreSQL destinations and delivers committed scoring changes with
River. It uses durable receipts, three-attempt defaults and explicit operator retries.

## Local setup

Local database settings are in the ignored `.env`. See `.env.example` for
the available settings.

```sh
go build -trimpath -o bin/log-services ./cmd/log-services
./bin/log-services -env-file .env migrate
./bin/log-services -env-file .env check
./bin/log-services -env-file .env serve
./bin/log-services -env-file owner.env install-peer-metadata   # optional, scoring schema owner
```

Each migration command can be repeated. Existing process environment variables
take precedence over the optional environment file. The deployment executable
contains its SQL migrations.

## Structure

- `internal/domain` owns source, integration, delivery and operator-control models.
- `internal/application/bootstrap` owns the startup gate and its narrow schema interface.
- `internal/application/management` owns live status and durable enable/pause use cases.
- `internal/presentation/httpapi` owns the private authenticated management API.
- `internal/infrastructure/config` validates the process environment.
- `internal/infrastructure/postgres` owns pgx, migration history, locking and schema repair.
- `cmd/log-services` wires configuration, signals and database commands.
- `deploy/ansible` contains the Linux deployment and environment templates.

Domain and application packages have no PostgreSQL, River or HTTP dependency.
The startup initializer is reusable by the future delivery runtime.

## Documentation

- [Arena/cloud synchronization design](docs/ARENA_SYNC_DESIGN.md) (proposed).
- [Step-by-step arena synchronization checklist](docs/ARENA_SYNC_PLAN.md).
- [Arena synchronization models and protocol review](docs/ARENA_SYNC_MODELS.md) (Step 1).
- [Arena synchronization storage and upgrade review](docs/ARENA_SYNC_STORAGE.md) (Step 2).
- [Local change capture and ownership review](docs/ARENA_SYNC_LOCAL_CAPTURE.md) (Step 3).
- [Authenticated peer receiver review](docs/ARENA_SYNC_RECEIVER.md) (Step 4).
- [Incoming application and winner projection review](docs/ARENA_SYNC_APPLICATION.md) (Step 5).
- [LAN forwarding, receipts and recovery review](docs/ARENA_SYNC_FORWARDING.md) (Step 6).
- [Cloud relay, complete-event catch-up and cursor recovery](docs/ARENA_SYNC_CLOUD.md) (Step 7).
- [Ownership-preserving snapshot recovery and retention](docs/ARENA_SYNC_SNAPSHOTS.md) (Step 8).
- [Peer configuration, credentials and progress](docs/ARENA_SYNC_MANAGEMENT.md) (Step 9 configuration checkpoint; activation pending).
- [Authority registry and new-record provisioning](docs/ARENA_SYNC_AUTHORITY.md) (Step 9.3).
- [Confirmed activation](docs/ARENA_SYNC_ACTIVATION.md) (9.4) and [arena delegation](docs/ARENA_SYNC_DELEGATION.md) (9.5).
- [Scoring UI change notifications](docs/ARENA_SYNC_NOTIFICATIONS.md) (Step 10).
- [Deployment and operations guide](docs/ARENA_SYNC_OPERATIONS.md) (Step 11).
- [Multi-node acceptance and resources](docs/ARENA_SYNC_ACCEPTANCE.md) (Step 12).
- [Peer API OpenAPI specification](docs/PEER_API.openapi.json).
- [Models and processing rules](docs/MODELS.md).
- [Database integration setup and architecture](docs/DATABASE_INTEGRATIONS.md).
- [Delivery, initialization and recovery](docs/DELIVERY.md).
- [Database startup, deployment and verification](docs/OPERATIONS.md).
- [Initial embedded migration](internal/infrastructure/postgres/migrations/0001_initial.sql).
- [Destination receipt model](schema/destination.sql).

## Verification

```sh
go test ./...
go vet ./...
LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test -race ./... -count=1
LOG_SERVICE_ACCEPTANCE=1 LOG_SERVICE_TEST_ENV_FILE="$PWD/.env" go test ./cmd/log-services -run TestMultiNodeAcceptance -v
```

The integration suite creates and removes isolated schemas in local PostgreSQL.
It verifies repeat startup, concurrent installation, missing-table repair,
transaction rollback and rejection of schema drift.

## Current status and follow-ups

Database configuration, consistent initialization/activation, incoming change delivery,
source acknowledgment, pause/resume and manual retries are implemented. The current
scoring source migration is published in `@musthida/scoring-entities@1.0.18` and applied
locally. The service automatically installs migration 0002 for grouped deliveries.

The current executable also contains opt-in peer capture, authenticated receipt/
application and LAN forwarding through service migration 0006. Sender, receiver
and application flags are independent and disabled by default. Event-wide streams
are supported; filtered routing and disconnected-node cloud catch-up remain in
the [tracked rollout](docs/ARENA_SYNC_PLAN.md). These review changes have not been
deployed to the active local service/database.

Step 7 adds complete-event cloud publication/retrieval through migration 0007,
with separate reception/application positions and fixed subscription generations.
Cloud/pull roles remain disabled by default. Step 8 adds bounded snapshot recovery
and conservative retention through service migration 0008 and private source
metadata v4. Snapshot recovery and pruning require separate explicit enablement.
Active deployments have not been changed by this review work.

Steps 9–12 add scoring metadata v5 and service migration 0010: authority registry and trusted
provisioning, adoption of existing records, confirmed peer activation (routes, grants, cloud
subscriptions/pulls), fenced arena delegation, 4 096-change groups, live UI refresh, deployment
validation (`install-peer-metadata`) and a five-process acceptance run. Synchronization stays
disabled until an operator completes the confirmed steps in the operations guide.

External API destinations, retention/archive policies, streaming large snapshots and
custom complex-cycle handlers remain documented follow-ups in `docs/DELIVERY.md`.
