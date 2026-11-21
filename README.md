# Log Services

Independent Go service for delivering incoming scoring changes to configured
PostgreSQL databases. The current draft defines the models and database
constraints for review.

Start with [the model design](docs/MODELS.md). The proposed service tables are
in [schema/service.sql](schema/service.sql), and the destination idempotency
table is in [schema/destination.sql](schema/destination.sql).

## Structure

- `internal/domain/source` owns scoring audit records, source identity and ingestion receipts.
- `internal/domain/integration` owns tested database configuration, selected tables and retry policy.
- `internal/domain/delivery` owns delivery state, attempt history and destination receipts.
- `internal/domain/service` owns the persisted enable/pause setting and worker heartbeat.

Domain packages use Go's standard library. They describe business data without
depending on HTTP, pgx, River, or an ORM. Application use cases will consume
narrow repository interfaces. Infrastructure adapters will implement those
interfaces. The process entry point will wire the adapters and HTTP handlers.

## Verify the models

With Go 1.25 or newer, run:

```sh
go test ./...
go vet ./...
```

These commands compile and inspect the model packages. Executable worker
behavior and its tests belong to the next implementation phase.

## Review and release

Review the SQL and model rules before generating versioned migrations.
The scoring log change is drafted in `../scoring-entities` and the backend's
Prisma schema. Shared-package publication and database migration follow approval.

The executable will install and upgrade its service and River tables automatically
before delivery becomes ready. See the startup lifecycle in the model design.

The planned PostgreSQL adapter is pgx. River will provide persistent job
execution in the service database. Its tables belong to River's migrations.
