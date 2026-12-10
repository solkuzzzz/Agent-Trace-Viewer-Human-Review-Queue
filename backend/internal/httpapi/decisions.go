package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

func (a *API) listApprovals(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "state", "traceId", "limit", "offset")
	if err != nil {
		writeError(w, 400, "invalid_query", "Unsupported or repeated query parameter")
		return
	}
	limit, offset, err := pagination(values)
	if err != nil {
		writeError(w, 400, "invalid_pagination", "limit must be 1..100 and offset must be nonnegative")
		return
	}
	state := "pending"
	if values.Has("state") {
		state = values.Get("state")
	}
	if state != "pending" && state != "decided" {
		writeError(w, 400, "invalid_state", "state must be pending or decided")
		return
	}
	items, err := a.opts.Store.ListApprovals(r.Context(), values.Get("traceId"), state, limit, offset)
	if err != nil {
		a.storeError(w, err)
		return
	}
	if items == nil {
		items = []domain.ApprovalRequest{}
	}
	writeJSON(w, 200, Page[domain.ApprovalRequest]{Items: items, Limit: limit, Offset: offset})
}

func (a *API) decide(w http.ResponseWriter, r *http.Request) {
	if _, err := query(r); err != nil {
		writeError(w, 400, "invalid_query", "Query parameters are not supported")
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		writeError(w, 415, "unsupported_media_type", "Expected application/json")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxDecisionBytes)
	input, err := decodeDecision(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, 413, "body_too_large", "Decision exceeds 64 KiB")
			return
		}
		writeError(w, 400, "invalid_decision", "Expected one valid decision object with no unknown or duplicate fields")
		return
	}
	decision, err := a.opts.Store.Decide(r.Context(), r.PathValue("id"), input)
	if err != nil {
		a.storeError(w, err)
		return
	}
	if a.opts.Publisher != nil {
		a.publishDecision(r.Context(), r.PathValue("id"), decision)
	}
	writeJSON(w, 201, decision)
}

func (a *API) publishDecision(parent context.Context, requestID string, decision domain.HumanDecision) {
	defer func() {
		if recover() != nil {
			a.opts.Logger.Error("decision event publisher panicked", "decisionId", decision.ID)
		}
	}()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), time.Second)
	defer cancel()
	err := a.opts.Publisher.Publish(ctx, DecisionEvent{Type: "approval.decided", SchemaVersion: 1, RequestID: requestID, DecisionID: decision.ID, SpanID: decision.SpanID, Verdict: decision.Verdict, DecidedAt: decision.DecidedAt})
	if err != nil {
		a.opts.Logger.Warn("decision committed but event notification failed", "decisionId", decision.ID)
	}
}

func decodeDecision(reader io.Reader) (domain.DecisionInput, error) {
	decoder := json.NewDecoder(reader)
	token, err := decoder.Token()
	if err != nil {
		return domain.DecisionInput{}, err
	}
	if token != json.Delim('{') {
		return domain.DecisionInput{}, errors.New("expected object")
	}
	fields := map[string]json.RawMessage{}
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return domain.DecisionInput{}, err
		}
		key, ok := keyToken.(string)
		if !ok {
			return domain.DecisionInput{}, errors.New("invalid property")
		}
		if _, exists := fields[key]; exists {
			return domain.DecisionInput{}, errors.New("duplicate field")
		}
		var raw json.RawMessage
		if err = decoder.Decode(&raw); err != nil {
			return domain.DecisionInput{}, err
		}
		switch key {
		case "verdict", "decidedBy", "rationale", "severity":
			var value string
			if string(raw) == "null" {
				return domain.DecisionInput{}, fmt.Errorf("%s cannot be null", key)
			}
			if err = json.Unmarshal(raw, &value); err != nil {
				return domain.DecisionInput{}, err
			}
			if key == "severity" && value != "low" && value != "medium" && value != "high" {
				return domain.DecisionInput{}, errors.New("invalid severity")
			}
		case "issueTags":
			var tags []json.RawMessage
			if string(raw) == "null" {
				return domain.DecisionInput{}, errors.New("issueTags cannot be null")
			}
			if err = json.Unmarshal(raw, &tags); err != nil {
				return domain.DecisionInput{}, err
			}
			for _, tag := range tags {
				var value string
				if string(tag) == "null" {
					return domain.DecisionInput{}, errors.New("tag cannot be null")
				}
				if err = json.Unmarshal(tag, &value); err != nil {
					return domain.DecisionInput{}, err
				}
			}
		case "editedArguments":
		default:
			return domain.DecisionInput{}, errors.New("unknown field")
		}
		fields[key] = raw
	}
	if _, err = decoder.Token(); err != nil {
		return domain.DecisionInput{}, err
	}
	var extra json.RawMessage
	if err = decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return domain.DecisionInput{}, err
	}
	body, err := json.Marshal(fields)
	if err != nil {
		return domain.DecisionInput{}, err
	}
	var input domain.DecisionInput
	if err = json.Unmarshal(body, &input); err != nil {
		return input, err
	}
	return input, input.Validate()
}

type exportWriter struct {
	http.ResponseWriter
	started bool
}

func (w *exportWriter) Write(p []byte) (int, error) {
	if len(p) > 0 {
		w.started = true
	}
	return w.ResponseWriter.Write(p)
}

func (a *API) export(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "traceId")
	if err != nil {
		writeError(w, 400, "invalid_query", "Only traceId is supported")
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", `attachment; filename="reviews.jsonl"`)
	w.Header().Set("Cache-Control", "no-store")
	stream := &exportWriter{ResponseWriter: w}
	if err = a.opts.Store.ExportDecisions(r.Context(), values.Get("traceId"), stream); err != nil {
		if stream.started {
			a.opts.Logger.Error("review export interrupted")
			panic(http.ErrAbortHandler)
		}
		a.storeError(w, err)
		return
	}
	if !stream.started {
		w.WriteHeader(200)
	}
}
