package parser

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
)

type object map[string]json.RawMessage
type field struct {
	name, kind string
	optional   bool
}

func asObject(raw json.RawMessage) (object, error) {
	var value object
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, fmt.Errorf("expected object: %w", err)
	}
	if value == nil {
		return nil, fmt.Errorf("expected object, received null")
	}
	return value, nil
}

func null(raw json.RawMessage) bool { return bytes.Equal(bytes.TrimSpace(raw), []byte("null")) }

func validate(raw json.RawMessage, fields ...field) (object, error) {
	obj, err := asObject(raw)
	if err != nil {
		return nil, err
	}
	for _, f := range fields {
		value, exists := obj[f.name]
		if !exists && f.optional {
			continue
		}
		if !exists {
			return nil, fmt.Errorf("%s is required", f.name)
		}
		if err := check(value, f.kind); err != nil {
			return nil, fmt.Errorf("%s: %w", f.name, err)
		}
	}
	return obj, nil
}

func check(raw json.RawMessage, kind string) error {
	if kind == "any" {
		return nil
	} // already validated by encoding/json
	if kind == "nullableNumber" {
		if null(raw) {
			return nil
		}
		kind = "number"
	}
	if kind == "nullableString" {
		if null(raw) {
			return nil
		}
		kind = "string"
	}
	if null(raw) {
		return fmt.Errorf("expected %s, received null", kind)
	}
	var target any
	switch kind {
	case "string", "id":
		target = new(string)
	case "number":
		target = new(float64)
	case "integer":
		target = new(int64)
	case "bool":
		target = new(bool)
	case "array":
		target = new([]json.RawMessage)
	case "object":
		target = new(object)
	case "strings":
		target = new([]string)
	default:
		return fmt.Errorf("unsupported validation rule %s", kind)
	}
	if err := json.Unmarshal(raw, target); err != nil {
		return fmt.Errorf("expected %s: %w", kind, err)
	}
	if kind == "id" && *target.(*string) == "" {
		return fmt.Errorf("identifier must not be empty")
	}
	if kind == "number" && (math.IsInf(*target.(*float64), 0) || math.IsNaN(*target.(*float64))) {
		return fmt.Errorf("number must be finite")
	}
	// Unmarshal accepts null array elements as empty strings; the TS contract does not.
	if kind == "strings" {
		var values []json.RawMessage
		_ = json.Unmarshal(raw, &values)
		for i, value := range values {
			if err := check(value, "string"); err != nil {
				return fmt.Errorf("item %d: %w", i, err)
			}
		}
	}
	return nil
}

func stringValue(raw json.RawMessage) string {
	var value string
	_ = json.Unmarshal(raw, &value)
	return value
}

func optionalNumbers(raw json.RawMessage, names ...string) error {
	fields := make([]field, 0, len(names))
	for _, name := range names {
		fields = append(fields, field{name, "number", true})
	}
	_, err := validate(raw, fields...)
	return err
}

func payloads(obj object) error {
	for _, spec := range []struct {
		key   string
		names []string
	}{
		{"usage", []string{"inputTokens", "outputTokens", "totalTokens"}},
		{"cost", []string{"inputUsd", "outputUsd", "totalUsd"}},
	} {
		if raw, ok := obj[spec.key]; ok {
			if err := optionalNumbers(raw, spec.names...); err != nil {
				return fmt.Errorf("%s: %w", spec.key, err)
			}
		}
	}
	if raw, ok := obj["tool"]; ok {
		tool, err := validate(raw, field{"toolCallId", "string", false}, field{"toolName", "string", false}, field{"riskTier", "string", false}, field{"arguments", "any", false}, field{"attempt", "number", true})
		if err != nil {
			return fmt.Errorf("tool: %w", err)
		}
		if !slices.Contains([]string{"read", "write", "execute"}, stringValue(tool["riskTier"])) {
			return fmt.Errorf("tool.riskTier is unsupported")
		}
	}
	if raw, ok := obj["llm"]; ok {
		llm, err := validate(raw, field{"model", "string", false}, field{"provider", "string", true}, field{"attempt", "number", true}, field{"messagesRedacted", "bool", true}, field{"requestedToolCalls", "array", true})
		if err != nil {
			return fmt.Errorf("llm: %w", err)
		}
		if calls, ok := llm["requestedToolCalls"]; ok {
			var entries []json.RawMessage
			_ = json.Unmarshal(calls, &entries)
			for i, entry := range entries {
				if _, err := validate(entry, field{"id", "string", false}, field{"name", "string", false}, field{"arguments", "any", false}); err != nil {
					return fmt.Errorf("llm.requestedToolCalls[%d]: %w", i, err)
				}
			}
		}
	}
	return nil
}
