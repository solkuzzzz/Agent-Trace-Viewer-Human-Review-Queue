package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

var (
	ErrNotFound        = errors.New("resource not found")
	ErrConflict        = errors.New("resource conflict")
	ErrInvalidDecision = errors.New("invalid decision")
)

// Trace follows the frontend contract. Source timestamps remain in milliseconds.
type Trace struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	StartTime   float64         `json:"startTime"`
	EndTime     *float64        `json:"endTime"`
	Spans       []Span          `json:"spans"`
	Decisions   []HumanDecision `json:"decisions"`
	ParseIssues []ParseIssue    `json:"parseIssues"`
}

type Span struct {
	ID                string                     `json:"id"`
	TraceID           string                     `json:"traceId"`
	ParentID          *string                    `json:"parentId"`
	Kind              string                     `json:"kind"`
	Name              string                     `json:"name"`
	StartTime         float64                    `json:"startTime"`
	EndTime           *float64                   `json:"endTime"`
	Status            string                     `json:"status"`
	StatusMessage     string                     `json:"statusMessage,omitempty"`
	Usage             json.RawMessage            `json:"usage,omitempty"`
	Cost              json.RawMessage            `json:"cost,omitempty"`
	Llm               json.RawMessage            `json:"llm,omitempty"`
	Tool              json.RawMessage            `json:"tool,omitempty"`
	UnknownAttributes map[string]json.RawMessage `json:"unknownAttributes"`
}

type ParseIssue struct {
	Severity      string `json:"severity"`
	Code          string `json:"code"`
	SpanID        string `json:"spanId,omitempty"`
	SpanIndex     *int   `json:"spanIndex,omitempty"`
	DecisionIndex *int   `json:"decisionIndex,omitempty"`
	Detail        string `json:"detail"`
}

type HumanDecision struct {
	ID              string          `json:"id"`
	SpanID          string          `json:"spanId"`
	Verdict         string          `json:"verdict"`
	EditedArguments json.RawMessage `json:"editedArguments,omitempty"`
	Rationale       string          `json:"rationale,omitempty"`
	IssueTags       []string        `json:"issueTags,omitempty"`
	Severity        string          `json:"severity,omitempty"`
	DecidedAt       int64           `json:"decidedAt"`
	DecidedBy       string          `json:"decidedBy"`
}

// DecisionInput intentionally excludes server-generated identifiers and timestamps.
type DecisionInput struct {
	Verdict         string          `json:"verdict"`
	EditedArguments json.RawMessage `json:"editedArguments,omitempty"`
	Rationale       string          `json:"rationale,omitempty"`
	IssueTags       []string        `json:"issueTags,omitempty"`
	Severity        string          `json:"severity,omitempty"`
	DecidedBy       string          `json:"decidedBy"`
}

func (d DecisionInput) Validate() error {
	if d.Verdict != "approve" && d.Verdict != "deny" && d.Verdict != "edit" {
		return fmt.Errorf("%w: verdict must be approve, deny or edit", ErrInvalidDecision)
	}
	if strings.TrimSpace(d.DecidedBy) == "" {
		return fmt.Errorf("%w: decidedBy is required", ErrInvalidDecision)
	}
	if d.Severity != "" && d.Severity != "low" && d.Severity != "medium" && d.Severity != "high" {
		return fmt.Errorf("%w: unsupported severity", ErrInvalidDecision)
	}
	if d.Verdict == "edit" && len(d.EditedArguments) == 0 {
		return fmt.Errorf("%w: edit requires editedArguments", ErrInvalidDecision)
	}
	if len(d.EditedArguments) > 0 && !json.Valid(d.EditedArguments) {
		return fmt.Errorf("%w: editedArguments must be JSON", ErrInvalidDecision)
	}
	if d.Verdict != "edit" && len(d.EditedArguments) > 0 {
		return fmt.Errorf("%w: editedArguments only applies to edit", ErrInvalidDecision)
	}
	return nil
}

type TraceSummary struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	StartTime float64  `json:"startTime"`
	EndTime   *float64 `json:"endTime"`
	SpanCount int      `json:"spanCount"`
}

type ApprovalRequest struct {
	ID      string `json:"id"`
	TraceID string `json:"traceId"`
	SpanID  string `json:"spanId"`
	State   string `json:"state"`
}

// ImportedTrace retains the source separately from the normalized frontend payload.
type ImportedTrace struct {
	Trace Trace
	Raw   json.RawMessage
}
