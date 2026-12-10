package httpapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
)

const MaxFileBytes = 10 * 1024 * 1024
const MaxRequestBytes = MaxFileBytes + 64*1024
const MaxDecisionBytes = 64 * 1024

var ErrUnavailable = errors.New("dependency unavailable")

type Store interface {
	CreateImport(context.Context, string, string, []byte) (string, error)
	GetImport(context.Context, string) (repository.ImportJob, error)
	ListTraces(context.Context, int, int) ([]domain.TraceSummary, error)
	GetTrace(context.Context, string) (domain.Trace, error)
	ListApprovals(context.Context, string, string, int, int) ([]domain.ApprovalRequest, error)
	Decide(context.Context, string, domain.DecisionInput) (domain.HumanDecision, error)
	ExportDecisions(context.Context, string, io.Writer) error
}

type DecisionEvent struct {
	Type          string `json:"type"`
	SchemaVersion int    `json:"schemaVersion"`
	RequestID     string `json:"requestId"`
	DecisionID    string `json:"decisionId"`
	SpanID        string `json:"spanId"`
	Verdict       string `json:"verdict"`
	DecidedAt     int64  `json:"decidedAt"`
}

type Publisher interface {
	Publish(context.Context, DecisionEvent) error
}

type Options struct {
	Store     Store
	Ready     func(context.Context) error
	Publisher Publisher
	Events    http.Handler
	Logger    *slog.Logger
}

type API struct {
	opts Options
	mux  *http.ServeMux
}

func New(opts Options) (*API, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("HTTP API requires a store")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	a := &API{opts: opts, mux: http.NewServeMux()}
	a.mux.HandleFunc("POST /api/v1/imports", a.importFile)
	a.mux.HandleFunc("GET /api/v1/imports/{id}", a.getImport)
	a.mux.HandleFunc("GET /api/v1/traces", a.listTraces)
	a.mux.HandleFunc("GET /api/v1/traces/{id}", a.getTrace)
	a.mux.HandleFunc("GET /api/v1/approvals", a.listApprovals)
	a.mux.HandleFunc("POST /api/v1/approvals/{id}/decision", a.decide)
	a.mux.HandleFunc("GET /api/v1/reviews/export", a.export)
	a.mux.HandleFunc("GET /api/v1/events", a.events)
	a.mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	a.mux.HandleFunc("GET /ready", a.ready)
	a.documentation()
	a.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "Resource not found")
	})
	return a, nil
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		w = headWriter{w}
	}
	state := &responseState{ResponseWriter: w}
	w = state
	w.Header().Set("X-Content-Type-Options", "nosniff")
	defer func() {
		if recovered := recover(); recovered != nil {
			if recovered == http.ErrAbortHandler {
				panic(recovered)
			}
			if state.committed {
				panic(http.ErrAbortHandler)
			}
			a.opts.Logger.Error("HTTP handler panic", "method", r.Method)
			writeError(w, http.StatusInternalServerError, "internal_error", "Internal server error")
		}
	}()
	_, pattern := a.mux.Handler(r)
	if pattern == "/" {
		allowed := ""
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			probe := r.Clone(r.Context())
			probe.Method = method
			_, match := a.mux.Handler(probe)
			if match != "/" && match != "" {
				if allowed != "" {
					allowed += ", "
				}
				allowed += method
				if method == http.MethodGet {
					allowed += ", HEAD"
				}
			}
		}
		if allowed != "" {
			w.Header().Set("Allow", allowed)
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Method not allowed")
			return
		}
	}
	a.mux.ServeHTTP(w, r)
}

type responseState struct {
	http.ResponseWriter
	committed bool
}

func (w *responseState) WriteHeader(status int) {
	if !w.committed {
		w.committed = true
		w.ResponseWriter.WriteHeader(status)
	}
}
func (w *responseState) Write(p []byte) (int, error) {
	if !w.committed {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}
func (w *responseState) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *responseState) FlushError() error {
	if !w.committed {
		w.WriteHeader(http.StatusOK)
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}
func (w *responseState) Flush() { _ = w.FlushError() }

type headWriter struct{ http.ResponseWriter }

func (w headWriter) Write(p []byte) (int, error) { return len(p), nil }

func (a *API) ready(w http.ResponseWriter, r *http.Request) {
	if a.opts.Ready == nil {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "Dependencies are not configured")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.opts.Ready(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "A required dependency is unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (a *API) events(w http.ResponseWriter, r *http.Request) {
	if a.opts.Events == nil {
		writeError(w, http.StatusNotImplemented, "events_not_configured", "SSE is not connected yet")
		return
	}
	a.opts.Events.ServeHTTP(w, r)
}
