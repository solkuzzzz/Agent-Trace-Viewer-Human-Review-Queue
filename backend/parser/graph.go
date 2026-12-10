package parser

import (
	"context"
	"fmt"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

// Every span has at most one parent. Iterative three-color traversal therefore
// detects every cycle in O(n) time without recursion or changing source links.
func graphIssues(ctx context.Context, trace *domain.Trace) error {
	parents := make(map[string]*string, len(trace.Spans))
	for _, span := range trace.Spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		parents[span.ID] = span.ParentID
	}
	for _, span := range trace.Spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		if span.ParentID != nil {
			if _, exists := parents[*span.ParentID]; !exists {
				trace.ParseIssues = append(trace.ParseIssues, issue("warn", "orphan_span", span.ID, nil, nil, fmt.Sprintf("parent %q not found", *span.ParentID)))
			}
		}
	}
	color := make(map[string]uint8, len(parents))
	for _, span := range trace.Spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		if color[span.ID] != 0 {
			continue
		}
		path := []string{}
		current := span.ID
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			parent, exists := parents[current]
			if !exists || color[current] == 2 {
				break
			}
			if color[current] == 1 {
				trace.ParseIssues = append(trace.ParseIssues, issue("error", "cycle_detected", current, nil, nil, "parent links contain a cycle"))
				break
			}
			color[current] = 1
			path = append(path, current)
			if parent == nil {
				break
			}
			current = *parent
		}
		for _, id := range path {
			color[id] = 2
		}
	}
	return nil
}
