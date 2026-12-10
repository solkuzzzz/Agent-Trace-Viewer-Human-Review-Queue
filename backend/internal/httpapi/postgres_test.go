package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers/legacy"
	"github.com/jackc/pgx/v5"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/service"
)

func database(t *testing.T) (*repository.Store, string) {
	t.Helper()
	connection := os.Getenv("TEST_DATABASE_URL")
	if connection == "" {
		t.Skip("set TEST_DATABASE_URL for PostgreSQL HTTP integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	schema := pgx.Identifier{"task2_" + rand.Text()}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	dsn := connection
	if strings.HasPrefix(connection, "postgres://") || strings.HasPrefix(connection, "postgresql://") {
		parsed, err := url.Parse(connection)
		if err != nil {
			t.Fatal(err)
		}
		q := parsed.Query()
		q.Set("search_path", schema)
		parsed.RawQuery = q.Encode()
		dsn = parsed.String()
	} else {
		dsn += " search_path='" + schema + "'"
	}
	store, err := repository.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err = store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return store, dsn
}

func responseValidator(t *testing.T) func(string, string, *httptest.ResponseRecorder) {
	t.Helper()
	raw, err := documentation.ReadFile("docs/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	doc, err := openapi3.NewLoader().LoadFromData(raw)
	if err != nil {
		t.Fatal(err)
	}
	router, err := legacy.NewRouter(doc)
	if err != nil {
		t.Fatal(err)
	}
	return func(method, path string, response *httptest.ResponseRecorder) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		route, params, err := router.FindRoute(req)
		if err != nil {
			t.Fatal(err)
		}
		input := &openapi3filter.ResponseValidationInput{RequestValidationInput: &openapi3filter.RequestValidationInput{Request: req, PathParams: params, Route: route}, Status: response.Code, Header: response.Header(), Body: io.NopCloser(strings.NewReader(response.Body.String()))}
		if err = openapi3filter.ValidateResponse(context.Background(), input); err != nil {
			t.Fatalf("%s %s: %v\n%s", method, path, err, response.Body.String())
		}
	}
}

func TestPostgresHTTPImportDecisionExportAndPersistence(t *testing.T) {
	store, dsn := database(t)
	ctx := context.Background()
	validate := responseValidator(t)
	var mu sync.Mutex
	events := []DecisionEvent{}
	api, err := New(Options{Store: store, Ready: store.Ready, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Publisher: publisherFunc(func(ctx context.Context, event DecisionEvent) error {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, event)
		return nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	processor := service.NewProcessor(service.PostgresStore{Store: store})
	importTrace := func(name string, raw []byte) string {
		t.Helper()
		w := upload(t, api, name, raw, false)
		if w.Code != 202 {
			t.Fatalf("upload: %d %s", w.Code, w.Body.String())
		}
		validate("POST", "/api/v1/imports", w)
		var response struct {
			JobID string `json:"jobId"`
		}
		if err = json.Unmarshal(w.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		state, err := store.TryStart(ctx, response.JobID, time.Minute)
		if err != nil || state.Status != domain.StartAcquired {
			t.Fatalf("start: %+v %v", state, err)
		}
		if err = processor.Process(ctx, response.JobID); err != nil {
			t.Fatal(err)
		}
		w = request(api, "GET", "/api/v1/imports/"+response.JobID, "", "")
		validate("GET", "/api/v1/imports/"+response.JobID, w)
		if !strings.Contains(w.Body.String(), `"state":"done"`) {
			t.Fatal(w.Body.String())
		}
		return response.JobID
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "fixtures", "valid.json"))
	if err != nil {
		t.Fatal(err)
	}
	importTrace("valid.json", raw)
	w := request(api, "GET", "/api/v1/traces/t1", "", "")
	validate("GET", "/api/v1/traces/t1", w)
	var trace domain.Trace
	if err = json.Unmarshal(w.Body.Bytes(), &trace); err != nil || len(trace.Spans) != 4 || len(trace.Decisions) != 1 {
		t.Fatalf("trace=%+v err=%v", trace, err)
	}
	w = request(api, "GET", "/api/v1/approvals?traceId=t1", "", "")
	validate("GET", "/api/v1/approvals?traceId=t1", w)
	if !strings.Contains(w.Body.String(), `"items":[]`) {
		t.Fatal("historical decision became pending")
	}
	demo := []byte(`{"id":"demo","name":"approval","startTime":0,"endTime":null,"spans":[{"id":"tool","traceId":"demo","parentId":null,"kind":"tool_call","name":"write","startTime":1,"endTime":null,"status":"awaiting_approval","tool":{"toolCallId":"call1","toolName":"write","riskTier":"write","arguments":{"path":"original.txt"}}}]}`)
	importTrace("demo.json", demo)
	w = request(api, "GET", "/api/v1/approvals?traceId=demo", "", "")
	validate("GET", "/api/v1/approvals?traceId=demo", w)
	var page Page[domain.ApprovalRequest]
	if err = json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Items) != 1 {
		t.Fatalf("queue=%+v err=%v", page, err)
	}
	path := "/api/v1/approvals/" + url.PathEscape(page.Items[0].ID) + "/decision"
	results := make(chan *httptest.ResponseRecorder, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- request(api, "POST", path, `{"verdict":"edit","editedArguments":{"path":"corrected.txt"},"decidedBy":"reviewer"}`, "application/json")
		}()
	}
	wg.Wait()
	close(results)
	counts := map[int]int{}
	for response := range results {
		validate("POST", path, response)
		counts[response.Code]++
	}
	if counts[201] != 1 || counts[409] != 1 {
		t.Fatal(counts)
	}
	mu.Lock()
	eventCount := len(events)
	mu.Unlock()
	if eventCount != 1 {
		t.Fatalf("events=%d", eventCount)
	}
	w = request(api, "GET", "/api/v1/reviews/export?traceId=demo", "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"corrected.txt"`) || !strings.Contains(w.Body.String(), `"demo"`) {
		t.Fatalf("export: %d %s", w.Code, w.Body.String())
	}
	reopened, err := repository.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	persisted, err := reopened.GetTrace(ctx, "demo")
	if err != nil || len(persisted.Decisions) != 1 || !strings.Contains(string(persisted.Spans[0].Tool), "original.txt") {
		t.Fatalf("persistence: %+v %v", persisted, err)
	}
	w = request(api, "GET", "/api/v1/traces?limit=1&offset=0", "", "")
	validate("GET", "/api/v1/traces?limit=1&offset=0", w)
	multi := `{"id":"a","name":"a","startTime":0,"endTime":null,"spans":[]}` + "\n" + `{"id":"b","name":"b","startTime":0,"endTime":null,"spans":[]}`
	jobID := importTrace("multi.jsonl", []byte(multi))
	job, err := store.GetImport(ctx, jobID)
	if err != nil || len(job.TraceIDs) != 2 {
		t.Fatalf("JSONL job=%+v err=%v", job, err)
	}
	if MaxFileBytes != repository.MaxImportBytes {
		t.Fatal("file limit differs from storage")
	}
}

func TestPostgresHTTPFailedImportAndUnknownResources(t *testing.T) {
	store, _ := database(t)
	ctx := context.Background()
	api, err := New(Options{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	w := upload(t, api, "bad.json", []byte(`{"bad":true}`), false)
	if w.Code != 202 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var response struct {
		JobID string `json:"jobId"`
	}
	if err = json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if _, err = store.TryStart(ctx, response.JobID, time.Minute); err != nil {
		t.Fatal(err)
	}
	err = service.NewProcessor(service.PostgresStore{Store: store}).Process(ctx, response.JobID)
	if !errors.Is(err, domain.ErrInvalidFormat) {
		t.Fatal(err)
	}
	if err = store.MarkFailed(ctx, response.JobID, "private SQL dependency details", 1); err != nil {
		t.Fatal(err)
	}
	w = request(api, "GET", "/api/v1/imports/"+response.JobID, "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"state":"failed"`) || strings.Contains(w.Body.String(), "private SQL") {
		t.Fatal(w.Body.String())
	}
	assertError(t, request(api, "GET", "/api/v1/traces/absent", "", ""), 404)
	assertError(t, request(api, "POST", "/api/v1/approvals/absent/decision", `{"verdict":"approve","decidedBy":"r"}`, "application/json"), 404)
}
