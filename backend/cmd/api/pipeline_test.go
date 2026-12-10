package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/config"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/httpapi"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
)

// Exercise the actual runtime pipeline, rather than calling Processor directly:
// HTTP -> PostgreSQL outbox -> RabbitMQ -> worker -> parser -> persisted trace.
func TestImportPipelineIntegration(t *testing.T) {
	databaseURL, rabbitURL := os.Getenv("TEST_DATABASE_URL"), os.Getenv("RABBITMQ_URL")
	if databaseURL == "" || rabbitURL == "" {
		t.Skip("requires TEST_DATABASE_URL and RABBITMQ_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	schema := pgx.Identifier{"pipeline_" + rand.Text()}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	dsn := databaseURL
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		parsed, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		query := parsed.Query()
		query.Set("search_path", schema)
		parsed.RawQuery = query.Encode()
		dsn = parsed.String()
	} else {
		dsn += " search_path='" + schema + "'"
	}
	store, err := repository.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cfg := config.Load()
	cfg.RabbitMQURL = rabbitURL
	cfg.RabbitMQQueue = "pipeline." + rand.Text()
	cfg.RabbitMQDLQ = cfg.RabbitMQQueue + ".dlq"
	queueAdmin, err := amqp.Dial(rabbitURL)
	if err != nil {
		t.Fatal(err)
	}
	defer queueAdmin.Close()
	defer func() {
		ch, err := queueAdmin.Channel()
		if err != nil {
			t.Error(err)
			return
		}
		defer ch.Close()
		for _, queue := range []string{cfg.RabbitMQQueue, cfg.RabbitMQDLQ} {
			if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
				t.Error(err)
			}
		}
	}()
	cfg.OutboxPollPeriod = 10 * time.Millisecond
	cfg.RetryDelay = 10 * time.Millisecond
	pipeline := &importPipeline{store: store, cfg: cfg, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	done := make(chan struct{})
	go func() { defer close(done); pipeline.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("pipeline did not stop")
		}
		if pipeline.ready.Load() {
			t.Error("stopped pipeline remained ready")
		}
	}()
	api, err := httpapi.New(httpapi.Options{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, raw string
		state     domain.JobState
	}{
		{"demo.json", `{"id":"demo","name":"approval","startTime":0,"endTime":null,"spans":[{"id":"s1","traceId":"demo","parentId":null,"kind":"tool_call","name":"write","startTime":1,"endTime":null,"status":"awaiting_approval"}]}`, domain.JobStateDone},
		{"bad.json", `{"bad":true}`, domain.JobStateFailed},
	} {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		part, err := form.CreateFormFile("file", tc.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = io.WriteString(part, tc.raw); err != nil {
			t.Fatal(err)
		}
		if err = form.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("POST", "/api/v1/imports", &body)
		req.Header.Set("Content-Type", form.FormDataContentType())
		response := httptest.NewRecorder()
		api.ServeHTTP(response, req)
		var imported struct {
			JobID string `json:"jobId"`
		}
		if response.Code != 202 || json.Unmarshal(response.Body.Bytes(), &imported) != nil || imported.JobID == "" {
			t.Fatalf("upload: %d %s", response.Code, response.Body.String())
		}
		for {
			job, err := store.GetImport(ctx, imported.JobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.State == tc.state {
				break
			}
			if job.State == domain.JobStateDone || job.State == domain.JobStateFailed {
				t.Fatalf("unexpected job state: %+v", job)
			}
			select {
			case <-ctx.Done():
				t.Fatal("import did not reach expected state", tc.state)
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	requests, err := store.ListApprovals(ctx, "demo", "pending", 100, 0)
	if err != nil || len(requests) != 1 {
		t.Fatalf("pending approvals: %+v, %v", requests, err)
	}
	response := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/api/v1/approvals/"+requests[0].ID+"/decision", strings.NewReader(`{"verdict":"edit","editedArguments":{"path":"demo.txt"},"decidedBy":"reviewer"}`))
	req.Header.Set("Content-Type", "application/json")
	api.ServeHTTP(response, req)
	if response.Code != 201 {
		t.Fatalf("decision: %d %s", response.Code, response.Body.String())
	}
	trace, err := store.GetTrace(ctx, "demo")
	if err != nil || len(trace.Decisions) != 1 || trace.Decisions[0].Verdict != "edit" {
		t.Fatalf("persisted trace: %+v %v", trace, err)
	}
}
