// Command demo demonstrates the complete local backend through its public API.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

type client struct {
	base string
	http *http.Client
}

func main() {
	base := flag.String("api", "http://localhost:8080", "Backend URL")
	timeout := flag.Duration("timeout", 90*time.Second, "Maximum demo duration")
	flag.Parse()
	parsed, err := url.Parse(*base)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		fmt.Fprintln(os.Stderr, "-api must be an HTTP(S) URL")
		os.Exit(1)
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, *timeout)
	defer cancel()
	c := client{base: strings.TrimRight(*base, "/"), http: &http.Client{Timeout: 10 * time.Second}}
	if err := c.run(ctx, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "DEMO FAILED:", err)
		os.Exit(1)
	}
}

func (c client) request(ctx context.Context, method, path, media string, body io.Reader, want int) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	response, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 12*1024*1024+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > 12*1024*1024 {
		return nil, fmt.Errorf("response exceeds demo size limit")
	}
	if response.StatusCode != want {
		return nil, fmt.Errorf("%s %s: expected HTTP %d, got %d: %.500s", method, path, want, response.StatusCode, raw)
	}
	return raw, nil
}

func pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(200 * time.Millisecond):
		return nil
	}
}

func (c client) upload(ctx context.Context, raw []byte, want string) error {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	file, err := form.CreateFormFile("file", "demo.json")
	if err != nil {
		return err
	}
	if _, err = file.Write(raw); err != nil {
		return err
	}
	if err = form.Close(); err != nil {
		return err
	}
	result, err := c.request(ctx, "POST", "/api/v1/imports", form.FormDataContentType(), &body, 202)
	if err != nil {
		return err
	}
	var created struct {
		JobID string `json:"jobId"`
	}
	if err = json.Unmarshal(result, &created); err != nil || created.JobID == "" {
		return fmt.Errorf("upload returned an invalid job ID")
	}
	for {
		raw, err := c.request(ctx, "GET", "/api/v1/imports/"+url.PathEscape(created.JobID), "", nil, 200)
		if err != nil {
			return err
		}
		var job struct {
			State string `json:"state"`
		}
		if err = json.Unmarshal(raw, &job); err != nil {
			return err
		}
		if job.State == want {
			return nil
		}
		if job.State != "queued" && job.State != "processing" {
			return fmt.Errorf("import expected %s, got %s", want, job.State)
		}
		if err = pause(ctx); err != nil {
			return err
		}
	}
}

func (c client) run(ctx context.Context, out io.Writer) error {
	fmt.Fprintln(out, "Backend demo: recorded traces and human review (synthetic actions only)")
	for {
		if _, err := c.request(ctx, "GET", "/ready", "", nil, 200); err == nil {
			break
		}
		if err := pause(ctx); err != nil {
			return fmt.Errorf("backend is not ready; start PostgreSQL, RabbitMQ and API: %w", err)
		}
	}
	fmt.Fprintln(out, "[1/7] API, PostgreSQL and import worker are ready")
	traceID := "demo-" + rand.Text()
	now := float64(time.Now().UnixMilli())
	root := "agent"
	trace := domain.Trace{ID: traceID, Name: "Demo: human review of three agent actions", StartTime: now,
		Spans: []domain.Span{{ID: root, TraceID: traceID, Kind: "agent", Name: "Demo agent", StartTime: now, Status: "running", UnknownAttributes: map[string]json.RawMessage{}}}}
	for _, verdict := range []string{"approve", "deny", "edit"} {
		trace.Spans = append(trace.Spans, domain.Span{ID: verdict, TraceID: traceID, ParentID: &root,
			Kind: "tool_call", Name: "Synthetic action: " + verdict, StartTime: now, Status: "awaiting_approval",
			Tool:              json.RawMessage(`{"toolCallId":"call-` + verdict + `","toolName":"write_demo","riskTier":"write","arguments":{"path":"/demo/original.txt"}}`),
			UnknownAttributes: map[string]json.RawMessage{}})
	}
	trace.Decisions, trace.ParseIssues = []domain.HumanDecision{}, []domain.ParseIssue{}
	rawTrace, err := json.Marshal(trace)
	if err != nil {
		return err
	}
	if err = c.upload(ctx, rawTrace, "done"); err != nil {
		return err
	}
	fmt.Fprintln(out, "[2/7] Trace imported through HTTP -> outbox -> RabbitMQ -> worker -> PostgreSQL")
	filter := "traceId=" + url.QueryEscape(traceID)
	raw, err := c.request(ctx, "GET", "/api/v1/approvals?"+filter, "", nil, 200)
	if err != nil {
		return err
	}
	var queue struct {
		Items []domain.ApprovalRequest `json:"items"`
	}
	if err = json.Unmarshal(raw, &queue); err != nil || len(queue.Items) != 3 {
		return fmt.Errorf("expected three pending approvals")
	}
	fmt.Fprintln(out, "[3/7] Three actions are waiting for human review")
	for _, approval := range queue.Items {
		input := domain.DecisionInput{Verdict: approval.SpanID, DecidedBy: "demo-reviewer", Rationale: "Backend demonstration"}
		if input.Verdict == "edit" {
			input.EditedArguments = json.RawMessage(`{"path":"/demo/corrected.txt"}`)
		}
		body, err := json.Marshal(input)
		if err != nil {
			return err
		}
		path := "/api/v1/approvals/" + url.PathEscape(approval.ID) + "/decision"
		if _, err = c.request(ctx, "POST", path, "application/json", bytes.NewReader(body), 201); err != nil {
			return err
		}
		if _, err = c.request(ctx, "POST", path, "application/json", bytes.NewReader(body), 409); err != nil {
			return err
		}
	}
	fmt.Fprintln(out, "[4/7] approve / deny / edit saved; repeated decisions rejected with HTTP 409")
	raw, err = c.request(ctx, "GET", "/api/v1/traces/"+url.PathEscape(traceID), "", nil, 200)
	if err != nil {
		return err
	}
	var persisted domain.Trace
	if err = json.Unmarshal(raw, &persisted); err != nil || len(persisted.Decisions) != 3 || len(persisted.Spans) != 4 {
		return fmt.Errorf("persisted trace does not contain four spans and three decisions")
	}
	for _, span := range persisted.Spans[1:] {
		var tool struct {
			Arguments struct {
				Path string `json:"path"`
			} `json:"arguments"`
		}
		if err = json.Unmarshal(span.Tool, &tool); err != nil || tool.Arguments.Path != "/demo/original.txt" {
			return fmt.Errorf("source tool arguments were changed")
		}
	}
	verdicts := map[string]bool{}
	for _, decision := range persisted.Decisions {
		verdicts[decision.Verdict] = true
		if decision.Verdict == "edit" {
			var arguments struct {
				Path string `json:"path"`
			}
			if err = json.Unmarshal(decision.EditedArguments, &arguments); err != nil || arguments.Path != "/demo/corrected.txt" {
				return fmt.Errorf("edited arguments were not persisted")
			}
		}
	}
	if !verdicts["approve"] || !verdicts["deny"] || !verdicts["edit"] {
		return fmt.Errorf("not all three verdicts were persisted")
	}
	raw, err = c.request(ctx, "GET", "/api/v1/approvals?"+filter, "", nil, 200)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(raw, &queue); err != nil || len(queue.Items) != 0 {
		return fmt.Errorf("decided actions remain in pending queue")
	}
	fmt.Fprintln(out, "[5/7] Decisions persisted; original trace and tool arguments preserved")
	exported, err := c.request(ctx, "GET", "/api/v1/reviews/export?"+filter, "", nil, 200)
	if err != nil {
		return err
	}
	lines := bytes.Split(bytes.TrimSpace(exported), []byte("\n"))
	if len(lines) != 3 {
		return fmt.Errorf("expected three JSONL export records")
	}
	for _, line := range lines {
		var record struct {
			TraceID string `json:"traceId"`
		}
		if err = json.Unmarshal(line, &record); err != nil || record.TraceID != traceID {
			return fmt.Errorf("invalid audit export record")
		}
	}
	fmt.Fprintln(out, "[6/7] Audit exported as three JSONL records:")
	fmt.Fprint(out, string(exported))
	if err = c.upload(ctx, []byte(`{"bad":true}`), "failed"); err != nil {
		return err
	}
	if err = c.upload(ctx, rawTrace, "failed"); err != nil {
		return err
	}
	fmt.Fprintln(out, "[7/7] Invalid input and duplicate trace rejected by asynchronous processing")
	fmt.Fprintln(out, "DEMO PASSED")
	fmt.Fprintln(out, "Trace:", c.base+"/api/v1/traces/"+url.PathEscape(traceID))
	fmt.Fprintln(out, "Audit:", c.base+"/api/v1/reviews/export?"+filter)
	fmt.Fprintln(out, "Swagger:", c.base+"/swagger/")
	return nil
}
