package domain

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestDecisionValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input DecisionInput
		valid bool
	}{
		{"approve", DecisionInput{Verdict: "approve", DecidedBy: "reviewer"}, true},
		{"edit", DecisionInput{Verdict: "edit", DecidedBy: "reviewer", EditedArguments: json.RawMessage(`{"path":"demo.txt"}`)}, true},
		{"explicit null", DecisionInput{Verdict: "edit", DecidedBy: "reviewer", EditedArguments: json.RawMessage(`null`)}, true},
		{"missing arguments", DecisionInput{Verdict: "edit", DecidedBy: "reviewer"}, false},
		{"invalid json", DecisionInput{Verdict: "edit", DecidedBy: "reviewer", EditedArguments: json.RawMessage(`{`)}, false},
		{"wrong verdict", DecisionInput{Verdict: "reject", DecidedBy: "reviewer"}, false},
		{"missing reviewer", DecisionInput{Verdict: "approve", DecidedBy: " "}, false},
		{"invalid severity", DecisionInput{Verdict: "deny", DecidedBy: "reviewer", Severity: "critical"}, false},
		{"unexpected edit", DecisionInput{Verdict: "approve", DecidedBy: "reviewer", EditedArguments: json.RawMessage(`{}`)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.input.Validate()
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v error=%v", tc.valid, err)
			}
			if err != nil && !errors.Is(err, ErrInvalidDecision) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
