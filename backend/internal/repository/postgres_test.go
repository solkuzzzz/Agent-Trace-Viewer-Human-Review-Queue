package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run real PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "test_" + newID()
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = identifier
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{pool: pool}
	t.Cleanup(s.Close)
	if err = s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err = s.Migrate(ctx); err != nil {
		t.Fatalf("migrations must be idempotent: %v", err)
	}
	return s
}

func newJob(t *testing.T, s *Store) string {
	t.Helper()
	id, err := s.CreateImport(context.Background(), "trace.json", "json", []byte(`{"id":"source"}`))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func startJob(t *testing.T, s *Store, id string) {
	t.Helper()
	r, err := s.TryStart(context.Background(), id, time.Minute)
	if err != nil || r.Status != domain.StartAcquired {
		t.Fatalf("start: %+v %v", r, err)
	}
}

func sampleTrace(id string, historical bool) domain.ImportedTrace {
	trace := domain.Trace{ID: id, Name: "Storage fixture", StartTime: 100, Spans: []domain.Span{
		{ID: "peer", TraceID: id, Kind: "tool_call", Name: "Approval", StartTime: 100, Status: "awaiting_approval", UnknownAttributes: map[string]json.RawMessage{"extra": json.RawMessage(`{"keep":true}`)}},
	}, Decisions: []domain.HumanDecision{}, ParseIssues: []domain.ParseIssue{}}
	if historical {
		trace.Decisions = append(trace.Decisions, domain.HumanDecision{ID: "d1", SpanID: "peer", Verdict: "approve", DecidedAt: 180, DecidedBy: "reviewer"})
	}
	raw, _ := json.Marshal(trace)
	return domain.ImportedTrace{Trace: trace, Raw: raw}
}

func TestPostgresJobOutboxAndLease(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := newJob(t, s)
	events, err := s.FetchUnpublished(ctx, 10)
	if err != nil || len(events) != 1 || events[0].JobID != id {
		t.Fatalf("outbox: %+v %v", events, err)
	}
	var msg domain.ImportMessage
	if err = json.Unmarshal(events[0].Payload, &msg); err != nil || msg.SchemaVersion != 1 || msg.EventID != events[0].EventID {
		t.Fatalf("message: %+v %v", msg, err)
	}
	format, raw, err := s.ImportSource(ctx, id)
	if err != nil || format != "json" || string(raw) != `{"id":"source"}` {
		t.Fatalf("source: %s %s %v", format, raw, err)
	}
	startJob(t, s, id)
	r, err := s.TryStart(ctx, id, time.Minute)
	if err != nil || r.Status != domain.StartBusy {
		t.Fatalf("active lease: %+v %v", r, err)
	}
	if _, err = s.pool.Exec(ctx, `UPDATE import_jobs SET updated_at=now()-interval '2 minutes' WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	startJob(t, s, id)
	if err = s.MarkFailed(ctx, id, "permanent", 2); err != nil {
		t.Fatal(err)
	}
	r, err = s.TryStart(ctx, id, time.Minute)
	if err != nil || r.Status != domain.StartAlreadyFailed || r.FailureReason != "permanent" {
		t.Fatalf("failed redelivery: %+v %v", r, err)
	}
	if _, err = s.TryStart(ctx, "missing", time.Minute); !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if err = s.MarkPublished(ctx, events[0].EventID, time.Now()); err != nil {
		t.Fatal(err)
	}
	events, err = s.FetchUnpublished(ctx, 10)
	if err != nil || len(events) != 0 {
		t.Fatalf("published: %+v %v", events, err)
	}
}

func TestPostgresImportIsAtomicAndIdempotent(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := newJob(t, s)
	startJob(t, s, id)
	item := sampleTrace("t1", true)
	if err := s.SaveImport(ctx, id, []domain.ImportedTrace{item}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveImport(ctx, id, []domain.ImportedTrace{item}); err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	trace, err := s.GetTrace(ctx, "t1")
	if err != nil || len(trace.Spans) != 1 || len(trace.Decisions) != 1 {
		t.Fatalf("trace: %+v %v", trace, err)
	}
	var extra map[string]bool
	if err = json.Unmarshal(trace.Spans[0].UnknownAttributes["extra"], &extra); err != nil || !extra["keep"] {
		t.Fatalf("lost unknown attributes: %+v %v", extra, err)
	}
	queue, err := s.ListApprovals(ctx, "t1", "pending", 100, 0)
	if err != nil || len(queue) != 0 {
		t.Fatalf("historical decision must not be pending: %+v %v", queue, err)
	}
	job, err := s.GetImport(ctx, id)
	if err != nil || job.State != domain.JobStateDone || len(job.TraceIDs) != 1 {
		t.Fatalf("job: %+v %v", job, err)
	}
	id2 := newJob(t, s)
	startJob(t, s, id2)
	err = s.SaveImport(ctx, id2, []domain.ImportedTrace{sampleTrace("t2", false), sampleTrace("t1", false)})
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("expected duplicate conflict: %v", err)
	}
	if _, err = s.GetTrace(ctx, "t2"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("partially committed batch: %v", err)
	}
	job, err = s.GetImport(ctx, id2)
	if err != nil || job.State != domain.JobStateProcessing {
		t.Fatalf("failed batch changed state: %+v %v", job, err)
	}
}

func TestPostgresConcurrentDecisionAndExport(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := newJob(t, s)
	startJob(t, s, id)
	if err := s.SaveImport(ctx, id, []domain.ImportedTrace{sampleTrace("t1", false)}); err != nil {
		t.Fatal(err)
	}
	queue, err := s.ListApprovals(ctx, "t1", "pending", 100, 0)
	if err != nil || len(queue) != 1 {
		t.Fatalf("queue: %+v %v", queue, err)
	}
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.Decide(ctx, queue[0].ID, domain.DecisionInput{Verdict: "edit", EditedArguments: json.RawMessage(`{"path":"demo.txt"}`), DecidedBy: "reviewer"})
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	success, conflicts := 0, 0
	for err := range results {
		switch {
		case err == nil:
			success++
		case errors.Is(err, domain.ErrConflict):
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if success != 1 || conflicts != 1 {
		t.Fatalf("success=%d conflicts=%d", success, conflicts)
	}
	var auditCount int
	if err = s.pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&auditCount); err != nil || auditCount != 1 {
		t.Fatalf("audit: %d %v", auditCount, err)
	}
	var out bytes.Buffer
	if err = s.ExportDecisions(ctx, "t1", &out); err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n"))
	if len(lines) != 1 || !json.Valid(lines[0]) {
		t.Fatalf("invalid JSONL: %s", out.Bytes())
	}
	var exported map[string]any
	if err = json.Unmarshal(lines[0], &exported); err != nil || exported["traceId"] != "t1" || exported["verdict"] != "edit" {
		t.Fatalf("export: %+v %v", exported, err)
	}
	trace, err := s.GetTrace(ctx, "t1")
	if err != nil || trace.Spans[0].Status != "awaiting_approval" || len(trace.Decisions) != 1 {
		t.Fatalf("historical span changed: %+v %v", trace, err)
	}
}

func TestPostgresBrokenLinksAndOrphanDecision(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := newJob(t, s)
	startJob(t, s, id)
	item := sampleTrace("broken", false)
	parent := "missing"
	item.Trace.Spans[0].ParentID = &parent
	item.Trace.Decisions = []domain.HumanDecision{{ID: "orphan", SpanID: "absent", Verdict: "deny", DecidedBy: "reviewer", DecidedAt: 10}}
	item.Trace.ParseIssues = []domain.ParseIssue{{Code: "orphan_span", Severity: "warn", SpanID: "peer", Detail: "missing parent"}}
	if err := s.SaveImport(ctx, id, []domain.ImportedTrace{item}); err != nil {
		t.Fatal(err)
	}
	trace, err := s.GetTrace(ctx, "broken")
	if err != nil || len(trace.ParseIssues) != 1 || len(trace.Decisions) != 1 || *trace.Spans[0].ParentID != "missing" {
		t.Fatalf("diagnostics lost: %+v %v", trace, err)
	}
}
