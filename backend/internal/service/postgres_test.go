package service

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/parser"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
)

func TestPostgresInputErrorClassification(t *testing.T) {
	for _, code := range []string{"22P02", "22P05", "22003", "22021"} {
		err := classifyInputError(fmt.Errorf("database: %w", &pgconn.PgError{Code: code}))
		if !errors.Is(err, domain.ErrInvalidFormat) {
			t.Fatalf("SQLSTATE %s was not permanent: %v", code, err)
		}
	}
	for _, err := range []error{nil, context.Canceled, &pgconn.PgError{Code: "08006"}, &pgconn.PgError{Code: "40001"}, domain.ErrConflict} {
		if result := classifyInputError(err); result != err {
			t.Fatalf("retryable error changed: %v -> %v", err, result)
		}
	}
}

func integrationStore(t *testing.T) *repository.Store {
	t.Helper()
	connection := os.Getenv("TEST_DATABASE_URL")
	if connection == "" {
		t.Skip("set TEST_DATABASE_URL for PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	schema := "task1_" + rand.Text()
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgx.ParseConfig(connection)
	if err != nil {
		t.Fatal(err)
	}
	// ConnString preserves DSNs/URLs with credentials; append a quoted schema
	// through parsed URL/runtime config rather than interpolating SQL values.
	var dsn string
	if strings.HasPrefix(connection, "postgres://") || strings.HasPrefix(connection, "postgresql://") {
		parsed, err := url.Parse(connection)
		if err != nil {
			t.Fatal(err)
		}
		query := parsed.Query()
		query.Set("search_path", identifier)
		parsed.RawQuery = query.Encode()
		dsn = parsed.String()
	} else {
		dsn = cfg.ConnString() + " search_path='" + identifier + "'"
	}
	store, err := repository.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err = store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestPostgresProcessorFixturesAndReplay(t *testing.T) {
	store := integrationStore(t)
	ctx := context.Background()
	processor := NewProcessor(PostgresStore{store})
	if parser.MaxImportBytes != repository.MaxImportBytes {
		t.Fatal("parser and storage size limits diverged")
	}
	for _, tc := range []struct {
		name, id         string
		spans, decisions int
	}{{"valid", "t1", 4, 1}, {"partial", "t2", 4, 1}, {"broken-links", "t3", 4, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "..", "..", "fixtures", tc.name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			jobID, err := store.CreateImport(ctx, tc.name+".json", "json", raw)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = store.TryStart(ctx, jobID, time.Minute); err != nil {
				t.Fatal(err)
			}
			if err = processor.Process(ctx, jobID); err != nil {
				t.Fatal(err)
			}
			if err = processor.Process(ctx, jobID); err != nil {
				t.Fatalf("replay: %v", err)
			}
			trace, err := store.GetTrace(ctx, tc.id)
			if err != nil || len(trace.Spans) != tc.spans || len(trace.Decisions) != tc.decisions {
				t.Fatalf("trace=%+v err=%v", trace, err)
			}
			if tc.name == "valid" {
				pending, err := store.ListApprovals(ctx, "t1", "pending", 100, 0)
				if err != nil || len(pending) != 0 {
					t.Fatalf("historical decision became pending: %+v %v", pending, err)
				}
			}
		})
	}
}

func TestPostgresProcessorBatchRollbackAndUnsupportedJSON(t *testing.T) {
	store := integrationStore(t)
	ctx := context.Background()
	processor := NewProcessor(PostgresStore{store})
	process := func(raw, format string) (string, error) {
		t.Helper()
		id, err := store.CreateImport(ctx, "demo."+format, format, []byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = store.TryStart(ctx, id, time.Minute); err != nil {
			t.Fatal(err)
		}
		return id, processor.Process(ctx, id)
	}
	if _, err := process(traceJSON, "json"); err != nil {
		t.Fatal(err)
	}
	batch := `{"id":"t2","name":"new","startTime":0,"endTime":null,"spans":[]}` + "\n" + traceJSON
	id, err := process(batch, "jsonl")
	if !errors.Is(err, domain.ErrInvalidFormat) || !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate trace classification: %v", err)
	}
	if _, err = store.GetTrace(ctx, "t2"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("partial batch was saved: %v", err)
	}
	job, err := store.GetImport(ctx, id)
	if err != nil || job.State != domain.JobStateProcessing {
		t.Fatalf("worker must own failure transition: %+v %v", job, err)
	}
	invalidJSONB := `{"id":"nul","name":"contains\u0000nul","startTime":0,"endTime":null,"spans":[]}`
	if !json.Valid([]byte(invalidJSONB)) {
		t.Fatal("test must use syntactically valid JSON")
	}
	if _, err = process(invalidJSONB, "json"); !errors.Is(err, domain.ErrInvalidFormat) {
		t.Fatalf("unsupported JSONB must be permanent: %v", err)
	}
}
