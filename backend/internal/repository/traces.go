package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

// SaveImport commits all JSONL records, approval requests and the job's final
// state in one transaction. Duplicate trace IDs roll back the entire import.
func (s *Store) SaveImport(ctx context.Context, jobID string, imported []domain.ImportedTrace) error {
	if len(imported) == 0 {
		return fmt.Errorf("%w: empty import", domain.ErrInvalidFormat)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	var state domain.JobState
	err = tx.QueryRow(ctx, `SELECT state FROM import_jobs WHERE id=$1 FOR UPDATE`, jobID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrJobNotFound
	}
	if err != nil {
		return err
	}
	if state == domain.JobStateDone {
		return nil
	}
	if state != domain.JobStateProcessing {
		return domain.ErrConflict
	}
	for i, item := range imported {
		if err = saveTrace(ctx, tx, jobID, i, item); err != nil {
			return classify(err)
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE import_jobs SET state='done',error='',updated_at=clock_timestamp() WHERE id=$1`, jobID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func saveTrace(ctx context.Context, tx pgx.Tx, jobID string, position int, item domain.ImportedTrace) error {
	t := item.Trace
	if t.ID == "" || !json.Valid(item.Raw) {
		return fmt.Errorf("%w: trace id and raw JSON are required", domain.ErrInvalidFormat)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO traces(id,job_id,position,name,start_time,end_time,raw_json) VALUES($1,$2,$3,$4,$5,$6,$7)`, t.ID, jobID, position, t.Name, t.StartTime, t.EndTime, item.Raw); err != nil {
		return err
	}
	spanIDs := map[string]bool{}
	for i, span := range t.Spans {
		payload, err := json.Marshal(span)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO spans(trace_id,id,parent_id,kind,status,position,payload) VALUES($1,$2,$3,$4,$5,$6,$7)`, t.ID, span.ID, span.ParentID, span.Kind, span.Status, i, payload); err != nil {
			return err
		}
		spanIDs[span.ID] = true
	}
	for i, issue := range t.ParseIssues {
		payload, err := json.Marshal(issue)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO parse_issues(trace_id,position,span_id,code,severity,detail,payload) VALUES($1,$2,NULLIF($3,''),$4,$5,$6,$7)`, t.ID, i, issue.SpanID, issue.Code, issue.Severity, issue.Detail, payload); err != nil {
			return err
		}
	}
	requests := map[string]string{}
	for _, span := range t.Spans {
		if span.Status == "awaiting_approval" {
			id, err := createRequest(ctx, tx, t.ID, span.ID)
			if err != nil {
				return err
			}
			requests[span.ID] = id
		}
	}
	for i, decision := range t.Decisions {
		var requestID *string
		if spanIDs[decision.SpanID] {
			id := requests[decision.SpanID]
			if id == "" {
				var err error
				id, err = createRequest(ctx, tx, t.ID, decision.SpanID)
				if err != nil {
					return err
				}
				requests[decision.SpanID] = id
			}
			requestID = &id
			if _, err := tx.Exec(ctx, `UPDATE approval_requests SET state='decided' WHERE id=$1`, id); err != nil {
				return err
			}
		}
		if err := insertDecision(ctx, tx, t.ID, requestID, i, decision); err != nil {
			return err
		}
	}
	return nil
}

func createRequest(ctx context.Context, tx pgx.Tx, traceID, spanID string) (string, error) {
	id := newID()
	_, err := tx.Exec(ctx, `INSERT INTO approval_requests(id,trace_id,span_id) VALUES($1,$2,$3)`, id, traceID, spanID)
	return id, err
}

func (s *Store) ListTraces(ctx context.Context, limit, offset int) ([]domain.TraceSummary, error) {
	if _, _, err := bounded(limit, offset); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT t.id,t.name,t.start_time,t.end_time,(SELECT count(*) FROM spans s WHERE s.trace_id=t.id) FROM traces t ORDER BY t.created_at DESC,t.id LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []domain.TraceSummary{}
	for rows.Next() {
		var item domain.TraceSummary
		if err = rows.Scan(&item.ID, &item.Name, &item.StartTime, &item.EndTime, &item.SpanCount); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *Store) GetTrace(ctx context.Context, id string) (domain.Trace, error) {
	// Repeatable read keeps metadata, spans and decisions from one DB snapshot.
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return domain.Trace{}, err
	}
	defer tx.Rollback(context.Background())
	t := domain.Trace{Spans: []domain.Span{}, Decisions: []domain.HumanDecision{}, ParseIssues: []domain.ParseIssue{}}
	err = tx.QueryRow(ctx, `SELECT id,name,start_time,end_time FROM traces WHERE id=$1`, id).Scan(&t.ID, &t.Name, &t.StartTime, &t.EndTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, domain.ErrNotFound
	}
	if err != nil {
		return t, err
	}
	if err = readPayloads(ctx, tx, `SELECT payload FROM spans WHERE trace_id=$1 ORDER BY position`, id, &t.Spans); err != nil {
		return t, err
	}
	if err = readPayloads(ctx, tx, `SELECT payload FROM human_decisions WHERE trace_id=$1 ORDER BY position,id`, id, &t.Decisions); err != nil {
		return t, err
	}
	if err = readPayloads(ctx, tx, `SELECT payload FROM parse_issues WHERE trace_id=$1 ORDER BY position`, id, &t.ParseIssues); err != nil {
		return t, err
	}
	return t, tx.Commit(ctx)
}

func readPayloads[T any](ctx context.Context, tx pgx.Tx, query, id string, out *[]T) error {
	rows, err := tx.Query(ctx, query, id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			return err
		}
		var item T
		if err = json.Unmarshal(raw, &item); err != nil {
			return err
		}
		*out = append(*out, item)
	}
	return rows.Err()
}
