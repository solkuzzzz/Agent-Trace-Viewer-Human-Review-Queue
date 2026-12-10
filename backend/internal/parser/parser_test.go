package parser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "fixtures", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func minimal(id string) string {
	return fmt.Sprintf(`{"id":%q,"name":"run","startTime":0,"endTime":null,"spans":[]}`, id)
}

func baseSpan() object {
	var span object
	_ = json.Unmarshal([]byte(`{"id":"s1","traceId":"t1","parentId":null,"kind":"tool_call","name":"tool","startTime":1,"endTime":null,"status":"awaiting_approval"}`), &span)
	return span
}

func withElements(t *testing.T, spans any, decisions any) []byte {
	t.Helper()
	obj := map[string]any{"id": "t1", "name": "run", "startTime": 0, "endTime": nil, "spans": spans}
	if decisions != nil {
		obj["decisions"] = decisions
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func codes(trace domain.Trace) map[string]int {
	result := map[string]int{}
	for _, p := range trace.ParseIssues {
		result[p.Code]++
	}
	return result
}

func TestFixtures(t *testing.T) {
	for _, tc := range []struct {
		name             string
		spans, decisions int
		want             map[string]int
	}{
		{"valid", 4, 1, map[string]int{}},
		{"partial", 4, 1, map[string]int{"invalid_span": 1, "duplicate_span_id": 1, "trace_id_mismatch": 1, "unknown_kind": 1, "clock_skew": 1, "missing_end_time": 1, "missing_edited_arguments": 1, "orphan_decision": 1, "invalid_decision": 1}},
		{"broken-links", 4, 0, map[string]int{"orphan_span": 1, "cycle_detected": 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := fixture(t, tc.name)
			items, err := Parse(context.Background(), raw, "json")
			if err != nil {
				t.Fatal(err)
			}
			trace := items[0].Trace
			if len(trace.Spans) != tc.spans || len(trace.Decisions) != tc.decisions || !reflect.DeepEqual(codes(trace), tc.want) {
				t.Fatalf("spans=%d decisions=%d codes=%v", len(trace.Spans), len(trace.Decisions), codes(trace))
			}
			if string(items[0].Raw) != string(raw) {
				t.Fatal("original source was changed")
			}
			if tc.name == "partial" && trace.Spans[1].TraceID != "wrong" {
				t.Fatal("source traceId mismatch must remain diagnosable")
			}
			if tc.name == "valid" && string(trace.Spans[2].UnknownAttributes["extraField"]) != `"kept"` {
				t.Fatal("unknown attribute lost")
			}
			if tc.name == "broken-links" && (trace.Spans[0].ParentID == nil || *trace.Spans[0].ParentID != "b") {
				t.Fatal("cycle source link was changed")
			}
		})
	}
}

func TestRejectInvalidEnvelopes(t *testing.T) {
	for _, raw := range []string{``, ` `, `null`, `[]`, `{}`, `{"id":"t1"}`, minimal(""), minimal("t1") + minimal("t2"), strings.Replace(minimal("t1"), `"startTime":0`, `"startTime":null`, 1), strings.Replace(minimal("t1"), `"spans":[]`, `"spans":null`, 1), strings.Replace(minimal("t1"), `"spans":[]`, `"spans":[],"decisions":null`, 1)} {
		items, err := Parse(context.Background(), []byte(raw), "json")
		if !errors.Is(err, domain.ErrInvalidFormat) || items != nil {
			t.Fatalf("input=%s items=%v error=%v", raw, items, err)
		}
	}
	if _, err := Parse(context.Background(), []byte(minimal("t1")), "yaml"); !errors.Is(err, domain.ErrInvalidFormat) {
		t.Fatal(err)
	}
	if _, err := Parse(context.Background(), []byte(strings.Repeat(" ", MaxImportBytes+1)), "json"); !errors.Is(err, domain.ErrInvalidFormat) {
		t.Fatal(err)
	}
}

func TestJSONLAtomicBatchAndLongLines(t *testing.T) {
	long := strings.Replace(minimal("t2"), `"run"`, `"`+strings.Repeat("x", 128*1024)+`"`, 1)
	raw := []byte(" \r\n" + minimal("t1") + "\r\n\n" + long)
	items, err := Parse(context.Background(), raw, "jsonl")
	if err != nil || len(items) != 2 || items[1].Trace.ID != "t2" {
		t.Fatalf("items=%d error=%v", len(items), err)
	}
	first := string(items[0].Raw)
	raw[3] = 'x'
	if string(items[0].Raw) != first {
		t.Fatal("source aliases scanner/input memory")
	}
	for _, raw := range []string{"\n \n", minimal("t1") + "\n{}", minimal("t1") + "\n" + minimal("t1"), minimal("t1") + "\n["} {
		items, err := Parse(context.Background(), []byte(raw), "jsonl")
		if !errors.Is(err, domain.ErrInvalidFormat) || items != nil {
			t.Fatalf("partial batch returned: %v %v", items, err)
		}
	}
}

func TestPreservePayloadsAndNormalizedUnknownAttributes(t *testing.T) {
	span := baseSpan()
	span["usage"] = json.RawMessage(`{"totalTokens":3,"vendorCount":9007199254740993}`)
	span["cost"] = json.RawMessage(`{"totalUsd":0.125,"currency":"USD"}`)
	span["llm"] = json.RawMessage(`{"model":"demo","messagesRedacted":true,"messages":[{"role":"user","content":"hi"}],"requestedToolCalls":[{"id":"c1","name":"write","arguments":{"path":"demo.txt"}}],"vendor":true}`)
	span["tool"] = json.RawMessage(`{"toolCallId":"c1","toolName":"write","riskTier":"write","arguments":{"path":"demo.txt"},"result":null,"vendor":42}`)
	span["unknownAttributes"] = json.RawMessage(`{"existing":{"deep":[1,null,true]}}`)
	span["extension"] = json.RawMessage(`9007199254740993`)
	item, err := ParseTrace(context.Background(), withElements(t, []object{span}, nil))
	if err != nil {
		t.Fatal(err)
	}
	got := item.Trace.Spans[0]
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var fields object
	if err = json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"usage", "cost", "llm", "tool"} {
		var want, actual any
		decoder := json.NewDecoder(strings.NewReader(string(span[key])))
		decoder.UseNumber()
		_ = decoder.Decode(&want)
		decoder = json.NewDecoder(strings.NewReader(string(fields[key])))
		decoder.UseNumber()
		_ = decoder.Decode(&actual)
		if !reflect.DeepEqual(want, actual) {
			t.Fatalf("lost %s", key)
		}
	}
	if string(got.UnknownAttributes["extension"]) != "9007199254740993" || got.UnknownAttributes["existing"] == nil {
		t.Fatal("unknown fields lost")
	}
	normalized, err := json.Marshal(item.Trace)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ParseTrace(context.Background(), normalized)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.UnknownAttributes, second.Trace.Spans[0].UnknownAttributes) {
		t.Fatalf("nested/dropped unknownAttributes: %+v", second.Trace.Spans[0].UnknownAttributes)
	}
	if _, exists := second.Trace.Spans[0].UnknownAttributes["unknownAttributes"]; exists {
		t.Fatal("unknownAttributes was nested")
	}
}

func TestNestedPayloadValidation(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"id", `null`}, {"parentId", `42`}, {"status", `"invalid"`}, {"statusMessage", `null`},
		{"usage", `{"totalTokens":"3"}`}, {"usage", `null`}, {"cost", `{"totalUsd":true}`},
		{"tool", `{"toolCallId":"c","toolName":"x","riskTier":"write"}`},
		{"tool", `{"toolCallId":"c","toolName":"x","riskTier":"delete","arguments":{}}`},
		{"llm", `{"model":null}`}, {"llm", `{"model":"m","requestedToolCalls":[{"id":"c","name":"x"}]}`},
		{"unknownAttributes", `null`},
	} {
		t.Run(tc.key+tc.value, func(t *testing.T) {
			span := baseSpan()
			span[tc.key] = json.RawMessage(tc.value)
			item, err := ParseTrace(context.Background(), withElements(t, []object{span}, nil))
			if err != nil || len(item.Trace.Spans) != 0 || codes(item.Trace)["invalid_span"] != 1 {
				t.Fatalf("trace=%+v error=%v", item.Trace, err)
			}
		})
	}
	for _, kind := range []string{`null`, `42`, `"new_kind"`} {
		span := baseSpan()
		span["kind"] = json.RawMessage(kind)
		item, err := ParseTrace(context.Background(), withElements(t, []object{span}, nil))
		if err != nil || len(item.Trace.Spans) != 1 || item.Trace.Spans[0].Kind != "span" || codes(item.Trace)["unknown_kind"] != 1 {
			t.Fatalf("kind=%s trace=%+v error=%v", kind, item.Trace, err)
		}
	}
}

func TestDecisionsKeepFirstValidAndOrphans(t *testing.T) {
	decisions := []json.RawMessage{
		json.RawMessage(`{"id":"bad","spanId":"s1","verdict":"edit","decidedAt":1,"decidedBy":"r"}`),
		json.RawMessage(`{"id":"d1","spanId":"s1","verdict":"edit","editedArguments":null,"decidedAt":2,"decidedBy":"r"}`),
		json.RawMessage(`{"id":"d2","spanId":"s1","verdict":"deny","decidedAt":3,"decidedBy":"r"}`),
		json.RawMessage(`{"id":"d1","spanId":"other","verdict":"approve","decidedAt":4,"decidedBy":"r"}`),
		json.RawMessage(`{"id":"orphan","spanId":"missing","verdict":"approve","decidedAt":5,"decidedBy":"r"}`),
		json.RawMessage(`{"id":"tags","spanId":"other","verdict":"approve","issueTags":[null],"decidedAt":5,"decidedBy":"r"}`),
		json.RawMessage(`{"id":"fraction","spanId":"other","verdict":"approve","decidedAt":1.5,"decidedBy":"r"}`),
	}
	item, err := ParseTrace(context.Background(), withElements(t, []object{baseSpan()}, decisions))
	if err != nil {
		t.Fatal(err)
	}
	if len(item.Trace.Decisions) != 2 || item.Trace.Decisions[0].ID != "d1" || string(item.Trace.Decisions[0].EditedArguments) != "null" || codes(item.Trace)["invalid_decision"] != 4 || codes(item.Trace)["orphan_decision"] != 1 {
		t.Fatalf("trace=%+v", item.Trace)
	}
}

func TestFirstValidSpanAndIssueIndexes(t *testing.T) {
	bad, good, duplicate := baseSpan(), baseSpan(), baseSpan()
	bad["status"] = json.RawMessage(`"bad"`)
	item, err := ParseTrace(context.Background(), withElements(t, []object{bad, good, duplicate}, nil))
	if err != nil || len(item.Trace.Spans) != 1 {
		t.Fatalf("%+v %v", item.Trace, err)
	}
	if *item.Trace.ParseIssues[0].SpanIndex != 0 || *item.Trace.ParseIssues[1].SpanIndex != 2 {
		t.Fatalf("wrong indexes: %+v", item.Trace.ParseIssues)
	}
}

func TestLargeGraphIsIterativeAndCancellation(t *testing.T) {
	spans := make([]object, 12000)
	for i := range spans {
		span := baseSpan()
		span["id"] = json.RawMessage(fmt.Sprintf(`"s%d"`, i))
		if i > 0 {
			span["parentId"] = json.RawMessage(fmt.Sprintf(`"s%d"`, i-1))
		}
		spans[i] = span
	}
	spans[0]["parentId"] = json.RawMessage(`"s11999"`)
	item, err := ParseTrace(context.Background(), withElements(t, spans, nil))
	if err != nil || len(item.Trace.Spans) != 12000 || codes(item.Trace)["cycle_detected"] != 1 {
		t.Fatalf("spans=%d codes=%v error=%v", len(item.Trace.Spans), codes(item.Trace), err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Parse(ctx, []byte(minimal("t1")), "json"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}

func TestExistingDiagnosticsAndEmptyArrays(t *testing.T) {
	raw := strings.Replace(minimal("t1"), `"spans":[]`, `"spans":[],"parseIssues":[{"severity":"warn","code":"orphan_span","spanId":"old","detail":"source issue"}]`, 1)
	item, err := ParseTrace(context.Background(), []byte(raw))
	if err != nil || len(item.Trace.ParseIssues) != 1 || item.Trace.Spans == nil || item.Trace.Decisions == nil {
		t.Fatalf("%+v %v", item.Trace, err)
	}
	raw = strings.Replace(raw, `"severity":"warn"`, `"severity":"invalid"`, 1)
	if _, err = ParseTrace(context.Background(), []byte(raw)); !errors.Is(err, domain.ErrInvalidFormat) {
		t.Fatalf("bad diagnostics: %v", err)
	}
}
