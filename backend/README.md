# Go backend

The backend is a modular monolith. This milestone implements the domain and
PostgreSQL storage foundation; the JSON/JSONL parser, application services and
product HTTP endpoints are the next milestone. The worker and broker packages
are implemented independently and are not yet wired to an import processor.

## Run

From the repository root:

```sh
docker compose up --build
```

The API currently serves `GET /health` and `GET /ready` on port 8080. At startup
it connects to PostgreSQL and applies embedded, ordered SQL migrations under a
transactional advisory lock. Startup fails if migration or connection fails.
Readiness checks PostgreSQL and RabbitMQ; liveness only checks the HTTP process.
RabbitMQ reconnect and application worker wiring remain integration work.

To run the API outside Compose, set `DATABASE_URL` and `RABBITMQ_URL` and run
`go run ./cmd/api` from `backend/`. Default credentials are for local development.
This MVP has no authentication and must use synthetic data in a local or closed
environment.

## Storage contract

- External trace/span identifiers are strings, scoped by trace where appropriate.
  Timestamps retain source milliseconds, including relative fixture times.
- `CreateImport` saves the file and outbox event in one transaction. The 10 MiB
  limit is also enforced in PostgreSQL. Jobs expose `traceIds` because one JSONL
  import may contain multiple complete traces, one per line.
- `TryStart` atomically claims a queued job or an expired processing lease.
  Completed jobs are skipped; failed jobs preserve the reason for DLQ recovery.
- `SaveImport` accepts normalized `domain.ImportedTrace` records from the future
  parser. It writes the entire batch and marks the job done in one transaction.
  Conflicting trace IDs roll back every record; redelivery of a done job is a no-op.
  The future processor must classify invalid/conflicting input as permanent errors.
- Original trace JSON and source file bytes are retained separately. Span payloads
  preserve optional fields and unknown attributes supplied by the parser. Parent
  links have no FK so cycles and missing parents remain diagnosable. Historical
  orphan decisions are retained without creating nonexistent spans.
- Awaiting spans produce approval requests. Historical decisions mark their
  request decided, so they cannot appear in the pending queue.
- `Decide` locks the request, saves one decision plus audit record and updates
  its state atomically. Concurrent decisions return one success and one
  `domain.ErrConflict` (to map to HTTP 409). Source spans remain unchanged.
- Decision export is JSONL and adds `traceId` to disambiguate span IDs.
  `decidedBy` is a demo label, not an authenticated identity.
- Trace/approval listing requires `limit` 1..100 and a nonnegative `offset`.

The outbox guarantees at-least-once delivery: concurrent publishers can publish
the same event, so the consumer must remain idempotent. Job leases use the
database clock. Set a lease longer than expected processing time; lease renewal
and fencing of long-running workers remain an integration concern.

## Verify

```sh
go test ./...
go vet ./...
go test -race ./...
```

PostgreSQL integration tests require a disposable database and permission to
create schemas. Every test creates and removes its own schema:

```sh
TEST_DATABASE_URL='postgres://traceviewer:traceviewer@localhost:5432/traceviewer_test?sslmode=disable' go test -race -v ./internal/repository
```

Without `TEST_DATABASE_URL`, integration tests explicitly skip. CI supplies a
real PostgreSQL 16 service and runs them with the race detector. Coverage includes
outbox creation, leases, atomic rollback of conflicting JSONL batches, idempotent
redelivery, historical decisions, broken links, concurrent reviewers and export.
