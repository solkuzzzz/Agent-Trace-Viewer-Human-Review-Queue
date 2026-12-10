package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

func (a *API) listTraces(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "limit", "offset")
	if err != nil {
		writeError(w, 400, "invalid_query", "Unsupported or repeated query parameter")
		return
	}
	limit, offset, err := pagination(values)
	if err != nil {
		writeError(w, 400, "invalid_pagination", "limit must be 1..100 and offset must be nonnegative")
		return
	}
	items, err := a.opts.Store.ListTraces(r.Context(), limit, offset)
	if err != nil {
		a.storeError(w, err)
		return
	}
	if items == nil {
		items = []domain.TraceSummary{}
	}
	writeJSON(w, 200, Page[domain.TraceSummary]{Items: items, Limit: limit, Offset: offset})
}

func (a *API) getTrace(w http.ResponseWriter, r *http.Request) {
	if _, err := query(r); err != nil {
		writeError(w, 400, "invalid_query", "Query parameters are not supported")
		return
	}
	trace, err := a.opts.Store.GetTrace(r.Context(), r.PathValue("id"))
	if err != nil {
		a.storeError(w, err)
		return
	}
	if trace.Spans == nil {
		trace.Spans = []domain.Span{}
	}
	if trace.Decisions == nil {
		trace.Decisions = []domain.HumanDecision{}
	}
	if trace.ParseIssues == nil {
		trace.ParseIssues = []domain.ParseIssue{}
	}
	for i := range trace.Spans {
		if trace.Spans[i].UnknownAttributes == nil {
			trace.Spans[i].UnknownAttributes = map[string]json.RawMessage{}
		}
	}
	writeJSON(w, 200, trace)
}
