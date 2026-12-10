// Package parser defensively normalizes recorded traces for the existing backend.
package parser

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

const MaxImportBytes = 10 * 1024 * 1024

// Parse returns a complete batch or an error. Bad elements within a valid trace
// become parseIssues; a bad trace envelope rejects the entire file.
func Parse(ctx context.Context, raw []byte, format string) ([]domain.ImportedTrace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(raw) == 0 || len(raw) > MaxImportBytes {
		return nil, invalid("file must contain 1..%d bytes", MaxImportBytes)
	}
	switch format {
	case "json":
		item, err := ParseTrace(ctx, raw)
		if err != nil {
			return nil, err
		}
		return []domain.ImportedTrace{item}, nil
	case "jsonl":
		scanner := bufio.NewScanner(bytes.NewReader(raw))
		scanner.Buffer(make([]byte, 4096), MaxImportBytes+1)
		items := []domain.ImportedTrace{}
		ids := map[string]bool{}
		line := 0
		for scanner.Scan() {
			line++
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			record := bytes.TrimSpace(scanner.Bytes())
			if len(record) == 0 {
				continue
			}
			trace, err := ParseTrace(ctx, record)
			if err != nil {
				return nil, fmt.Errorf("JSONL line %d: %w", line, err)
			}
			if ids[trace.Trace.ID] {
				return nil, invalid("JSONL line %d: duplicate trace id %q", line, trace.Trace.ID)
			}
			ids[trace.Trace.ID] = true
			items = append(items, trace)
		}
		if err := scanner.Err(); err != nil {
			return nil, invalid("read JSONL: %v", err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(items) == 0 {
			return nil, invalid("JSONL has no trace records")
		}
		return items, nil
	default:
		return nil, invalid("unsupported format %q: expected json or jsonl", format)
	}
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", domain.ErrInvalidFormat, fmt.Sprintf(format, args...))
}

// ParseTrace retains source JSON and parent links; it does not build or mutate
// the UI tree. Cancellation is checked between records and validation steps.
func ParseTrace(ctx context.Context, raw json.RawMessage) (domain.ImportedTrace, error) {
	if err := ctx.Err(); err != nil {
		return domain.ImportedTrace{}, err
	}
	if len(raw) == 0 || len(raw) > MaxImportBytes {
		return domain.ImportedTrace{}, invalid("trace exceeds size limits")
	}
	obj, err := validate(raw, field{"id", "id", false}, field{"name", "string", false}, field{"startTime", "number", false}, field{"endTime", "nullableNumber", false}, field{"spans", "array", false}, field{"decisions", "array", true}, field{"parseIssues", "array", true})
	if err != nil {
		return domain.ImportedTrace{}, invalid("trace: %v", err)
	}
	trace := domain.Trace{Spans: []domain.Span{}, Decisions: []domain.HumanDecision{}, ParseIssues: []domain.ParseIssue{}}
	// Decode metadata individually: invalid elements must not reject the envelope.
	_ = json.Unmarshal(obj["id"], &trace.ID)
	_ = json.Unmarshal(obj["name"], &trace.Name)
	_ = json.Unmarshal(obj["startTime"], &trace.StartTime)
	_ = json.Unmarshal(obj["endTime"], &trace.EndTime)
	seen := map[string]bool{}
	var rawSpans []json.RawMessage
	_ = json.Unmarshal(obj["spans"], &rawSpans)
	for i, rawSpan := range rawSpans {
		if err := ctx.Err(); err != nil {
			return domain.ImportedTrace{}, err
		}
		span, unknownKind, err := parseSpan(rawSpan)
		if err != nil {
			trace.ParseIssues = append(trace.ParseIssues, issue("error", "invalid_span", "", &i, nil, err.Error()))
			continue
		}
		if seen[span.ID] {
			trace.ParseIssues = append(trace.ParseIssues, issue("error", "duplicate_span_id", span.ID, &i, nil, "duplicate span id; first valid occurrence retained"))
			continue
		}
		seen[span.ID] = true
		trace.Spans = append(trace.Spans, span)
		if span.TraceID != trace.ID {
			trace.ParseIssues = append(trace.ParseIssues, issue("warn", "trace_id_mismatch", span.ID, &i, nil, fmt.Sprintf("span traceId %q differs from %q", span.TraceID, trace.ID)))
		}
		if unknownKind {
			trace.ParseIssues = append(trace.ParseIssues, issue("warn", "unknown_kind", span.ID, &i, nil, "unknown kind normalized to span"))
		}
		if span.EndTime == nil && span.Status != "running" && span.Status != "awaiting_approval" {
			trace.ParseIssues = append(trace.ParseIssues, issue("warn", "missing_end_time", span.ID, &i, nil, "finished span has no endTime"))
		}
		if span.EndTime != nil && *span.EndTime < span.StartTime {
			trace.ParseIssues = append(trace.ParseIssues, issue("warn", "clock_skew", span.ID, &i, nil, "endTime precedes startTime"))
		}
	}
	var rawDecisions []json.RawMessage
	_ = json.Unmarshal(obj["decisions"], &rawDecisions)
	decisionIDs, decidedSpans := map[string]bool{}, map[string]bool{}
	for i, rawDecision := range rawDecisions {
		if err := ctx.Err(); err != nil {
			return domain.ImportedTrace{}, err
		}
		decision, code, err := parseDecision(rawDecision)
		if err != nil {
			trace.ParseIssues = append(trace.ParseIssues, issue("error", code, decision.SpanID, nil, &i, err.Error()))
			continue
		}
		if decisionIDs[decision.ID] || decidedSpans[decision.SpanID] {
			trace.ParseIssues = append(trace.ParseIssues, issue("error", "invalid_decision", decision.SpanID, nil, &i, "duplicate decision id or repeated decision for span; first valid occurrence retained"))
			continue
		}
		decisionIDs[decision.ID], decidedSpans[decision.SpanID] = true, true
		if !seen[decision.SpanID] {
			trace.ParseIssues = append(trace.ParseIssues, issue("warn", "orphan_decision", decision.SpanID, nil, &i, "decision refers to a missing span"))
		}
		trace.Decisions = append(trace.Decisions, decision)
	}
	if err := graphIssues(ctx, &trace); err != nil {
		return domain.ImportedTrace{}, err
	}
	// Accept an already normalized Trace without losing its diagnostics.
	var previous []json.RawMessage
	_ = json.Unmarshal(obj["parseIssues"], &previous)
	issueKeys := map[string]bool{}
	for _, p := range trace.ParseIssues {
		key, _ := json.Marshal(p)
		issueKeys[string(key)] = true
	}
	for i, rawIssue := range previous {
		if err := ctx.Err(); err != nil {
			return domain.ImportedTrace{}, err
		}
		prior, err := parseIssue(rawIssue)
		if err != nil {
			return domain.ImportedTrace{}, invalid("parseIssues[%d]: %v", i, err)
		}
		key, _ := json.Marshal(prior)
		if !issueKeys[string(key)] {
			trace.ParseIssues = append(trace.ParseIssues, prior)
			issueKeys[string(key)] = true
		}
	}
	if err := ctx.Err(); err != nil {
		return domain.ImportedTrace{}, err
	}
	return domain.ImportedTrace{Trace: trace, Raw: bytes.Clone(raw)}, nil
}

func issue(severity, code, spanID string, spanIndex, decisionIndex *int, detail string) domain.ParseIssue {
	// Copy indexes rather than retaining a caller's loop variable.
	var si, di *int
	if spanIndex != nil {
		v := *spanIndex
		si = &v
	}
	if decisionIndex != nil {
		v := *decisionIndex
		di = &v
	}
	return domain.ParseIssue{Severity: severity, Code: code, SpanID: spanID, SpanIndex: si, DecisionIndex: di, Detail: detail}
}
