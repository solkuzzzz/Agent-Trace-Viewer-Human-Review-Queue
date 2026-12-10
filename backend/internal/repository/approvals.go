package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

func (s *Store) ListApprovals(ctx context.Context, traceID, state string, limit, offset int) ([]domain.ApprovalRequest, error) {
	if state != "pending" && state != "decided" {
		return nil, fmt.Errorf("state must be pending or decided")
	}
	if _, _, err := bounded(limit, offset); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id,trace_id,span_id,state FROM approval_requests WHERE state=$1 AND ($2='' OR trace_id=$2) ORDER BY created_at,id LIMIT $3 OFFSET $4`, state, traceID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []domain.ApprovalRequest{}
	for rows.Next() {
		var item domain.ApprovalRequest
		if err = rows.Scan(&item.ID, &item.TraceID, &item.SpanID, &item.State); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// Decide locks the request so competing reviewers produce one decision and
// one conflict. The audit entry is committed in the same transaction.
func (s *Store) Decide(ctx context.Context, requestID string, input domain.DecisionInput) (domain.HumanDecision, error) {
	if err := input.Validate(); err != nil {
		return domain.HumanDecision{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.HumanDecision{}, err
	}
	defer tx.Rollback(context.Background())
	var traceID, spanID, state string
	err = tx.QueryRow(ctx, `SELECT trace_id,span_id,state FROM approval_requests WHERE id=$1 FOR UPDATE`, requestID).Scan(&traceID, &spanID, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.HumanDecision{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.HumanDecision{}, err
	}
	if state != "pending" {
		return domain.HumanDecision{}, domain.ErrConflict
	}
	decision := domain.HumanDecision{ID: newID(), SpanID: spanID, Verdict: input.Verdict, EditedArguments: input.EditedArguments, Rationale: input.Rationale, IssueTags: input.IssueTags, Severity: input.Severity, DecidedAt: time.Now().UnixMilli(), DecidedBy: input.DecidedBy}
	var position int
	if err = tx.QueryRow(ctx, `SELECT COALESCE(max(position)+1,0) FROM human_decisions WHERE trace_id=$1`, traceID).Scan(&position); err != nil {
		return decision, err
	}
	if err = insertDecision(ctx, tx, traceID, &requestID, position, decision); err != nil {
		return decision, classify(err)
	}
	if _, err = tx.Exec(ctx, `UPDATE approval_requests SET state='decided' WHERE id=$1`, requestID); err != nil {
		return decision, err
	}
	return decision, tx.Commit(ctx)
}

func insertDecision(ctx context.Context, tx pgx.Tx, traceID string, requestID *string, position int, d domain.HumanDecision) error {
	payload, err := json.Marshal(d)
	if err != nil {
		return err
	}
	tags := d.IssueTags
	if tags == nil {
		tags = []string{}
	}
	tagJSON, err := json.Marshal(tags)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO human_decisions(trace_id,id,request_id,span_id,verdict,edited_arguments,rationale,issue_tags,severity,decided_at,decided_by,position,payload) VALUES($1,$2,$3,$4,$5,$6,$7,$8,NULLIF($9,''),$10,$11,$12,$13)`, traceID, d.ID, requestID, d.SpanID, d.Verdict, d.EditedArguments, d.Rationale, tagJSON, d.Severity, d.DecidedAt, d.DecidedBy, position, payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO audit_events(id,trace_id,decision_id,payload) VALUES($1,$2,$3,$4)`, newID(), traceID, d.ID, payload)
	return err
}

// ExportDecisions writes text JSONL without buffering the complete audit trail.
// traceId in the export disambiguates span IDs from different traces.
func (s *Store) ExportDecisions(ctx context.Context, traceID string, w io.Writer) error {
	rows, err := s.pool.Query(ctx, `SELECT payload || jsonb_build_object('traceId',trace_id) FROM human_decisions WHERE ($1='' OR trace_id=$1) ORDER BY decided_at,trace_id,id`, traceID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var payload []byte
		if err = rows.Scan(&payload); err != nil {
			return err
		}
		if _, err = w.Write(append(payload, '\n')); err != nil {
			return err
		}
	}
	return rows.Err()
}
