package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
)

type testStore struct {
	mu                    sync.Mutex
	err                   error
	job                   repository.ImportJob
	trace                 domain.Trace
	createCalls           int
	filename, format, raw string
	limit, offset         int
	state, traceFilter    string
	decided               bool
	decisionCalls         int
	input                 domain.DecisionInput
	exportFn              func(io.Writer) error
	panicRead             bool
}

func (s *testStore) CreateImport(ctx context.Context, name, format string, raw []byte) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createCalls++
	s.filename = name
	s.format = format
	s.raw = string(raw)
	return "j1", s.err
}
func (s *testStore) GetImport(context.Context, string) (repository.ImportJob, error) {
	return s.job, s.err
}
func (s *testStore) ListTraces(ctx context.Context, limit, offset int) ([]domain.TraceSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.limit, s.offset = limit, offset
	return nil, s.err
}
func (s *testStore) GetTrace(context.Context, string) (domain.Trace, error) {
	if s.panicRead {
		panic("private database details")
	}
	return s.trace, s.err
}
func (s *testStore) ListApprovals(ctx context.Context, traceID, state string, limit, offset int) ([]domain.ApprovalRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state, s.traceFilter, s.limit, s.offset = state, traceID, limit, offset
	return nil, s.err
}
func (s *testStore) Decide(ctx context.Context, id string, input domain.DecisionInput) (domain.HumanDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.decisionCalls++
	if s.err != nil {
		return domain.HumanDecision{}, s.err
	}
	if s.decided {
		return domain.HumanDecision{}, domain.ErrConflict
	}
	s.decided = true
	s.input = input
	return domain.HumanDecision{ID: "d1", SpanID: "s1", Verdict: input.Verdict, EditedArguments: input.EditedArguments, DecidedAt: 123, DecidedBy: input.DecidedBy}, nil
}
func (s *testStore) ExportDecisions(ctx context.Context, id string, w io.Writer) error {
	if s.exportFn != nil {
		return s.exportFn(w)
	}
	return s.err
}

type publisherFunc func(context.Context, DecisionEvent) error

func (f publisherFunc) Publish(ctx context.Context, event DecisionEvent) error { return f(ctx, event) }

func newTestAPI(t *testing.T, s *testStore, change func(*Options)) *API {
	t.Helper()
	opts := Options{Store: s, Ready: func(context.Context) error { return nil }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if change != nil {
		change(&opts)
	}
	api, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return api
}

func request(api http.Handler, method, path, body, media string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if media != "" {
		r.Header.Set("Content-Type", media)
	}
	w := httptest.NewRecorder()
	api.ServeHTTP(w, r)
	return w
}

func assertError(t *testing.T, w *httptest.ResponseRecorder, status int) {
	t.Helper()
	var response ErrorResponse
	if w.Code != status || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") || json.Unmarshal(w.Body.Bytes(), &response) != nil || response.Code == "" || response.Message == "" {
		t.Fatalf("status=%d header=%v body=%s", w.Code, w.Header(), w.Body.String())
	}
}

func upload(t *testing.T, api http.Handler, name string, data []byte, extra bool) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, err := form.CreateFormFile("file", name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = part.Write(data); err != nil {
		t.Fatal(err)
	}
	if extra {
		if err = form.WriteField("extra", "value"); err != nil {
			t.Fatal(err)
		}
	}
	if err = form.Close(); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/api/v1/imports", &body)
	r.Header.Set("Content-Type", form.FormDataContentType())
	w := httptest.NewRecorder()
	api.ServeHTTP(w, r)
	return w
}

func TestUploadAndLimits(t *testing.T) {
	s := &testStore{}
	api := newTestAPI(t, s, nil)
	w := upload(t, api, "demo.JSONL", []byte("{}\n"), false)
	if w.Code != 202 || s.format != "jsonl" || s.raw != "{}\n" || w.Header().Get("Location") != "/api/v1/imports/j1" {
		t.Fatalf("upload: %d %s %+v", w.Code, w.Body.String(), s)
	}
	for _, tc := range []struct {
		name   string
		data   []byte
		extra  bool
		status int
	}{{"demo.txt", []byte("{}"), false, 422}, {"demo.json", nil, false, 400}, {"demo.json", []byte("{}"), true, 400}, {"demo.json", bytes.Repeat([]byte("x"), MaxFileBytes+1), false, 413}} {
		assertError(t, upload(t, api, tc.name, tc.data, tc.extra), tc.status)
	}
	if s.createCalls != 1 {
		t.Fatalf("invalid upload reached storage %d times", s.createCalls)
	}
	assertError(t, request(api, "POST", "/api/v1/imports", "{}", "application/json"), 415)
	assertError(t, request(api, "POST", "/api/v1/imports", "bad", "multipart/form-data"), 400)
	assertError(t, request(api, "POST", "/api/v1/imports", "bad", "multipart/form-data; boundary=broken"), 400)
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	_ = form.Close()
	assertError(t, request(api, "POST", "/api/v1/imports", body.String(), form.FormDataContentType()), 400)
}

func TestMultipartRequestLimitAndDuplicateFiles(t *testing.T) {
	s := &testStore{}
	api := newTestAPI(t, s, nil)
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for range 2 {
		p, _ := form.CreateFormFile("file", "demo.json")
		_, _ = p.Write([]byte("{}"))
	}
	_ = form.Close()
	assertError(t, request(api, "POST", "/api/v1/imports", body.String(), form.FormDataContentType()), 400)
	body.Reset()
	form = multipart.NewWriter(&body)
	p, _ := form.CreateFormFile("file", "demo.json")
	_, _ = p.Write([]byte("{}"))
	_ = form.Close()
	body.WriteString(strings.Repeat(" ", MaxRequestBytes))
	r := httptest.NewRequest("POST", "/api/v1/imports", bytes.NewReader(body.Bytes()))
	r.ContentLength = -1
	r.Header.Set("Content-Type", form.FormDataContentType())
	w := httptest.NewRecorder()
	api.ServeHTTP(w, r)
	assertError(t, w, 413)
	if s.createCalls != 0 {
		t.Fatal("invalid multipart was persisted")
	}
}

func TestPaginationFiltersAndEmptyCollections(t *testing.T) {
	s := &testStore{}
	api := newTestAPI(t, s, nil)
	w := request(api, "GET", "/api/v1/traces?limit=7&offset=2", "", "")
	if w.Code != 200 || s.limit != 7 || s.offset != 2 || !strings.Contains(w.Body.String(), `"items":[]`) {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	w = request(api, "GET", "/api/v1/approvals?state=decided&traceId=t1", "", "")
	if w.Code != 200 || s.state != "decided" || s.traceFilter != "t1" || s.limit != 20 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	for _, path := range []string{"/api/v1/traces?limit=0", "/api/v1/traces?limit=101", "/api/v1/traces?offset=-1", "/api/v1/traces?limit=abc", "/api/v1/traces?offset=99999999999999999999999", "/api/v1/traces?limit=1&limit=2", "/api/v1/traces?other=x", "/api/v1/traces?limit=%zz", "/api/v1/approvals?state=", "/api/v1/approvals?state=bad", "/api/v1/approvals?limit=0", "/api/v1/traces/t1?x=y", "/api/v1/imports/j1?x=y", "/api/v1/reviews/export?limit=1"} {
		assertError(t, request(api, "GET", path, "", ""), 400)
	}
	w = request(api, "GET", "/api/v1/traces/t1", "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"spans":[]`) || !strings.Contains(w.Body.String(), `"parseIssues":[]`) {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

func TestDecisionValidation(t *testing.T) {
	valid := `{"verdict":"approve","decidedBy":"reviewer"}`
	for _, body := range []string{``, `null`, `[]`, `{}`, valid + ` {}`, valid + ` junk`, `{"verdict":"approve","verdict":"deny","decidedBy":"r"}`, `{"verdict":"approve","decidedBy":"r","id":"fake"}`, `{"verdict":"edit","decidedBy":"r"}`, `{"verdict":"reject","decidedBy":"r"}`, `{"verdict":"approve","decidedBy":" "}`, `{"verdict":"approve","decidedBy":"r","rationale": null}`, `{"verdict":"approve","decidedBy":"r","severity":""}`, `{"verdict":"approve","decidedBy":"r","issueTags":[null]}`, `{"verdict":"approve","decidedBy":"r","issueTags":null}`, `{"verdict":"approve","decidedBy":"r","editedArguments":{}}`} {
		s := &testStore{}
		api := newTestAPI(t, s, nil)
		w := request(api, "POST", "/api/v1/approvals/a1/decision", body, "application/json")
		assertError(t, w, 400)
		if s.decisionCalls != 0 {
			t.Fatalf("invalid input reached store: %s", body)
		}
	}
	s := &testStore{}
	api := newTestAPI(t, s, nil)
	assertError(t, request(api, "POST", "/api/v1/approvals/a1/decision", valid, "text/plain"), 415)
	assertError(t, request(api, "POST", "/api/v1/approvals/a1/decision", valid+strings.Repeat(" ", MaxDecisionBytes), "application/json"), 413)
	w := request(api, "POST", "/api/v1/approvals/a1/decision", `{"verdict":"edit","decidedBy":"r","editedArguments":null}`, "application/json; charset=utf-8")
	if w.Code != 201 || string(s.input.EditedArguments) != "null" {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

func TestPublisherPanicDoesNotInvalidateCommittedDecision(t *testing.T) {
	s := &testStore{}
	api := newTestAPI(t, s, func(o *Options) {
		o.Publisher = publisherFunc(func(context.Context, DecisionEvent) error { panic("notification bug") })
	})
	w := request(api, "POST", "/api/v1/approvals/a1/decision", `{"verdict":"approve","decidedBy":"r"}`, "application/json")
	if w.Code != 201 || !s.decided {
		t.Fatalf("committed decision was reported as failed: %d %s", w.Code, w.Body.String())
	}
	s = &testStore{err: &pgconn.PgError{Code: "22P05", Message: "private SQL details"}}
	api = newTestAPI(t, s, nil)
	assertError(t, request(api, "POST", "/api/v1/approvals/a1/decision", `{"verdict":"edit","editedArguments":"\u0000","decidedBy":"r"}`, "application/json"), 422)
}

func TestConcurrentDecisionsPublishOnlyAfterSuccess(t *testing.T) {
	s := &testStore{}
	var published atomic.Int32
	api := newTestAPI(t, s, func(o *Options) {
		o.Publisher = publisherFunc(func(ctx context.Context, event DecisionEvent) error {
			s.mu.Lock()
			committed := s.decided
			s.mu.Unlock()
			if !committed || event.RequestID != "a1" || event.Type != "approval.decided" {
				return errors.New("event before commit")
			}
			published.Add(1)
			return errors.New("notification unavailable")
		})
	})
	statuses := make(chan int, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := request(api, "POST", "/api/v1/approvals/a1/decision", `{"verdict":"approve","decidedBy":"r"}`, "application/json")
			statuses <- w.Code
		}()
	}
	wg.Wait()
	close(statuses)
	counts := map[int]int{}
	for status := range statuses {
		counts[status]++
	}
	if counts[201] != 1 || counts[409] != 1 || published.Load() != 1 {
		t.Fatalf("statuses=%v published=%d", counts, published.Load())
	}
	s = &testStore{err: domain.ErrConflict}
	var failedEvent atomic.Bool
	api = newTestAPI(t, s, func(o *Options) {
		o.Publisher = publisherFunc(func(context.Context, DecisionEvent) error { failedEvent.Store(true); return nil })
	})
	assertError(t, request(api, "POST", "/api/v1/approvals/a1/decision", `{"verdict":"deny","decidedBy":"r"}`, "application/json"), 409)
	if failedEvent.Load() {
		t.Fatal("failed decision produced an event")
	}
}

func TestErrorMappingReadinessAndMethods(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
	}{{domain.ErrNotFound, 404}, {domain.ErrJobNotFound, 404}, {domain.ErrConflict, 409}, {domain.ErrInvalidFormat, 422}, {domain.ErrInvalidDecision, 400}, {ErrUnavailable, 503}, {context.DeadlineExceeded, 503}, {errors.New("SELECT password FROM secret"), 500}} {
		api := newTestAPI(t, &testStore{err: tc.err}, nil)
		w := request(api, "GET", "/api/v1/imports/j1", "", "")
		assertError(t, w, tc.status)
		if strings.Contains(w.Body.String(), "password") || strings.Contains(w.Body.String(), "SELECT") {
			t.Fatal("internal error leaked")
		}
	}
	api := newTestAPI(t, &testStore{job: repository.ImportJob{Error: "password=private"}}, func(o *Options) {
		o.Ready = func(context.Context) error { return errors.New("postgres password=secret") }
	})
	assertError(t, request(api, "GET", "/ready", "", ""), 503)
	w := request(api, "GET", "/api/v1/imports/j1", "", "")
	if w.Code != 200 || strings.Contains(w.Body.String(), "private") {
		t.Fatalf("unsafe job: %s", w.Body.String())
	}
	assertError(t, request(api, "GET", "/unknown", "", ""), 404)
	w = request(api, "DELETE", "/api/v1/traces", "", "")
	assertError(t, w, 405)
	if w.Header().Get("Allow") != "GET, HEAD" {
		t.Fatal(w.Header())
	}
	w = request(api, "HEAD", "/api/v1/traces", "", "")
	if w.Code != 200 || w.Body.Len() != 0 {
		t.Fatalf("HEAD: %d %s", w.Code, w.Body.String())
	}
	api = newTestAPI(t, &testStore{panicRead: true}, nil)
	assertError(t, request(api, "GET", "/api/v1/traces/t1", "", ""), 500)
	api = newTestAPI(t, &testStore{}, func(o *Options) { o.Ready = nil })
	assertError(t, request(api, "GET", "/ready", "", ""), 503)
}

func TestExportSuccessAndFailure(t *testing.T) {
	s := &testStore{exportFn: func(w io.Writer) error {
		_, err := io.WriteString(w, "{\"id\":\"d1\",\"traceId\":\"t1\"}\n")
		return err
	}}
	api := newTestAPI(t, s, nil)
	w := request(api, "GET", "/api/v1/reviews/export?traceId=t1", "", "")
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/x-ndjson" || !strings.Contains(w.Header().Get("Content-Disposition"), "reviews.jsonl") || !json.Valid(bytes.TrimSpace(w.Body.Bytes())) {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	api = newTestAPI(t, &testStore{}, nil)
	w = request(api, "GET", "/api/v1/reviews/export", "", "")
	if w.Code != 200 || w.Body.Len() != 0 {
		t.Fatalf("empty: %d %s", w.Code, w.Body.String())
	}
	api = newTestAPI(t, &testStore{err: ErrUnavailable}, nil)
	w = request(api, "GET", "/api/v1/reviews/export", "", "")
	assertError(t, w, 503)
	if w.Header().Get("Content-Disposition") != "" {
		t.Fatal("error offered as download")
	}
	api = newTestAPI(t, &testStore{exportFn: func(w io.Writer) error { _, _ = io.WriteString(w, strings.Repeat("x", 8192)); return ErrUnavailable }}, nil)
	server := httptest.NewServer(api)
	defer server.Close()
	response, err := http.Get(server.URL + "/api/v1/reviews/export")
	if err == nil {
		defer response.Body.Close()
		_, err = io.ReadAll(response.Body)
	}
	if err == nil {
		t.Fatal("partial export was reported as complete")
	}
}

func TestDocumentationAndSSEExtension(t *testing.T) {
	api := newTestAPI(t, &testStore{}, nil)
	for _, path := range []string{"/health", "/ready", "/swagger/", "/swagger/swagger-ui.css", "/swagger/swagger-ui-bundle.js", "/openapi.yaml"} {
		w := request(api, "GET", path, "", "")
		if w.Code != 200 || w.Body.Len() == 0 {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
	}
	assertError(t, request(api, "GET", "/api/v1/events", "", ""), 501)
	api = newTestAPI(t, &testStore{}, func(o *Options) {
		o.Events = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: ready\ndata: {}\n\n")
			if err := http.NewResponseController(w).Flush(); err != nil {
				panic(err)
			}
		})
	})
	w := request(api, "GET", "/api/v1/events", "", "")
	if w.Code != 200 || !w.Flushed || !strings.Contains(w.Body.String(), "event: ready") {
		t.Fatalf("SSE extension: %d %s", w.Code, w.Body.String())
	}
	raw, err := documentation.ReadFile("docs/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	doc, err := openapi3.NewLoader().LoadFromData(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err = doc.Validate(context.Background()); err != nil {
		t.Fatal(err)
	}
	decisionSchema := doc.Components.Schemas["DecisionInput"].Value
	for _, input := range []map[string]any{{"verdict": "edit", "decidedBy": "r"}, {"verdict": "approve", "decidedBy": "r", "editedArguments": map[string]any{}}} {
		if err := decisionSchema.VisitJSON(input); err == nil {
			t.Fatalf("OpenAPI accepts invalid decision: %+v", input)
		}
	}
	if err := decisionSchema.VisitJSON(map[string]any{"verdict": "edit", "decidedBy": "r", "editedArguments": nil}); err != nil {
		t.Fatalf("OpenAPI rejects edit with explicit null: %v", err)
	}
	for _, path := range []string{"/api/v1/imports", "/api/v1/imports/{id}", "/api/v1/traces", "/api/v1/traces/{id}", "/api/v1/approvals", "/api/v1/approvals/{id}/decision", "/api/v1/reviews/export", "/api/v1/events", "/health", "/ready"} {
		if doc.Paths.Find(path) == nil {
			t.Fatal(fmt.Sprintf("missing operation %s", path))
		}
	}
}
