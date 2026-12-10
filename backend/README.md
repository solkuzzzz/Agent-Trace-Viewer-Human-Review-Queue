# Go backend

The backend is a modular monolith. The HTTP API, PostgreSQL outbox, RabbitMQ,
worker pool and JSON/JSONL import processor run together in `cmd/api`.
All packages and tests belong to the single `backend/go.mod` module.

For the completed local teaching MVP, follow the [backend demonstration guide](../docs/backend-demo.md).
It runs seven checks against the real HTTP API, including all three decisions,
audit export and invalid imports. Frontend and SSE are outside this first milestone.

## Run

From the repository root:

```sh
docker compose up --build
```

The API serves `/api/v1` on port 8080. Swagger UI is at `/swagger/` and its
embedded OpenAPI document at `/openapi.yaml`; both also work through the
frontend Nginx proxy. At startup
it connects to PostgreSQL and applies embedded, ordered SQL migrations under a
transactional advisory lock. Startup fails if migration or connection fails.
Readiness checks PostgreSQL and RabbitMQ; liveness only checks the HTTP process.
The pipeline reconnects to RabbitMQ and recreates its consumer and publisher
after a connection or channel failure. Readiness stays unavailable until the
pipeline is running. During an outage, uploads remain durably queued in PostgreSQL.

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
- `SaveImport` accepts normalized `domain.ImportedTrace` records from the
  parser in `internal/parser`. It writes the entire batch and marks the job done in one transaction.
  Conflicting trace IDs roll back every record; redelivery of a done job is a no-op.
  The processor classifies invalid/conflicting input as permanent errors.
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

Upload with `curl -F file=@../fixtures/valid.json http://localhost:8080/api/v1/imports`.
Poll `GET /api/v1/imports/{jobId}`, then read `/api/v1/traces/{traceId}`.
Pending requests are at `/api/v1/approvals`; submit JSON decisions to
`POST /api/v1/approvals/{id}/decision` and export `/api/v1/reviews/export`.
`GET /api/v1/events` returns 501 until the events module is implemented;
its assignment is preserved in [the events/simulator task](../docs/backend-events-simulator.md).

PostgreSQL integration tests require a disposable database and permission to
create schemas. Every test creates and removes its own schema:

```sh
TEST_DATABASE_URL='postgres://traceviewer:traceviewer@localhost:5432/traceviewer_test?sslmode=disable' go test -race -v ./internal/repository
```

Without `TEST_DATABASE_URL`, integration tests explicitly skip. CI supplies a
real PostgreSQL 16 service and runs them with the race detector. Coverage includes
outbox creation, leases, atomic rollback of conflicting JSONL batches, idempotent
redelivery, historical decisions, broken links, concurrent reviewers and export.
CI also supplies RabbitMQ and exercises the runtime pipeline from HTTP upload
through the real outbox, broker and worker to persisted traces and decisions.
