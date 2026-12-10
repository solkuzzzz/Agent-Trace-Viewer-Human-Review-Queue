package parser

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

var spanKinds = []string{"agent", "llm_call", "tool_call", "retrieval", "generating", "event", "span"}
var spanStatuses = []string{"ok", "error", "warning", "running", "awaiting_approval", "cancelled"}

func parseSpan(raw json.RawMessage) (domain.Span, bool, error) {
	obj, err := validate(raw, field{"id", "id", false}, field{"traceId", "id", false}, field{"parentId", "nullableString", false}, field{"name", "string", false}, field{"startTime", "number", false}, field{"endTime", "nullableNumber", false}, field{"status", "string", false}, field{"statusMessage", "string", true}, field{"unknownAttributes", "object", true})
	if err != nil {
		return domain.Span{}, false, err
	}
	if !slices.Contains(spanStatuses, stringValue(obj["status"])) {
		return domain.Span{}, false, fmt.Errorf("unsupported status")
	}
	if err = payloads(obj); err != nil {
		return domain.Span{}, false, err
	}
	kind := stringValue(obj["kind"])
	unknownKind := !slices.Contains(spanKinds, kind)
	if unknownKind {
		kind = "span"
	}
	// Avoid decoding an invalid kind into a string: it is deliberately normalized.
	delete(obj, "kind")
	normalized, err := json.Marshal(obj)
	if err != nil {
		return domain.Span{}, false, err
	}
	span := domain.Span{Kind: kind, UnknownAttributes: map[string]json.RawMessage{}}
	if err = json.Unmarshal(normalized, &span); err != nil {
		return domain.Span{}, false, err
	}
	for _, key := range []string{"id", "traceId", "parentId", "kind", "name", "startTime", "endTime", "status", "statusMessage", "usage", "cost", "llm", "tool", "unknownAttributes"} {
		delete(obj, key)
	}
	for key, value := range obj {
		span.UnknownAttributes[key] = value
	}
	return span, unknownKind, nil
}

func parseDecision(raw json.RawMessage) (domain.HumanDecision, string, error) {
	obj, err := validate(raw, field{"id", "id", false}, field{"spanId", "id", false}, field{"verdict", "string", false}, field{"decidedAt", "integer", false}, field{"decidedBy", "string", false}, field{"rationale", "string", true}, field{"issueTags", "strings", true}, field{"severity", "string", true})
	if err != nil {
		return domain.HumanDecision{}, "invalid_decision", err
	}
	var decision domain.HumanDecision
	if err = json.Unmarshal(raw, &decision); err != nil {
		return decision, "invalid_decision", err
	}
	if !slices.Contains([]string{"approve", "deny", "edit"}, decision.Verdict) {
		return decision, "invalid_decision", fmt.Errorf("unsupported verdict")
	}
	if severity, exists := obj["severity"]; exists && !slices.Contains([]string{"low", "medium", "high"}, stringValue(severity)) {
		return decision, "invalid_decision", fmt.Errorf("unsupported severity")
	}
	if _, exists := obj["editedArguments"]; decision.Verdict == "edit" && !exists {
		return decision, "missing_edited_arguments", fmt.Errorf("edit requires editedArguments")
	}
	return decision, "", nil
}

func parseIssue(raw json.RawMessage) (domain.ParseIssue, error) {
	obj, err := validate(raw, field{"severity", "string", false}, field{"code", "string", false}, field{"detail", "string", false}, field{"spanId", "string", true}, field{"spanIndex", "integer", true}, field{"decisionIndex", "integer", true})
	if err != nil {
		return domain.ParseIssue{}, err
	}
	if !slices.Contains([]string{"warn", "error"}, stringValue(obj["severity"])) {
		return domain.ParseIssue{}, fmt.Errorf("unsupported issue severity")
	}
	if !slices.Contains([]string{"orphan_span", "missing_end_time", "clock_skew", "unknown_kind", "unparseable_arguments", "duplicate_span_id", "cycle_detected", "invalid_trace", "invalid_decision", "missing_edited_arguments", "trace_id_mismatch", "orphan_decision", "invalid_span"}, stringValue(obj["code"])) {
		return domain.ParseIssue{}, fmt.Errorf("unsupported issue code")
	}
	var result domain.ParseIssue
	if err = json.Unmarshal(raw, &result); err != nil {
		return result, err
	}
	if (result.SpanIndex != nil && *result.SpanIndex < 0) || (result.DecisionIndex != nil && *result.DecisionIndex < 0) {
		return result, fmt.Errorf("issue indexes must be nonnegative")
	}
	return result, nil
}
