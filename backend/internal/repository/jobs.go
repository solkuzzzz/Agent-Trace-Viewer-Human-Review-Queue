package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

const MaxImportBytes = 10 * 1024 * 1024

// CreateImport commits source data and its outbox event together. RabbitMQ is
// deliberately not involved in the HTTP-side transaction.
func (s *Store) CreateImport(ctx context.Context, filename, format string, raw []byte) (string, error) {
	if (format != "json" && format != "jsonl") || len(raw) == 0 || len(raw) > MaxImportBytes {
		return "", fmt.Errorf("%w: JSON/JSONL file must contain 1..%d bytes", domain.ErrInvalidFormat, MaxImportBytes)
	}
	jobID, eventID := newID(), newID()
	payload, err := json.Marshal(domain.ImportMessage{EventID: eventID, JobID: jobID, SchemaVersion: domain.ImportMessageSchemaVersion})
	if err != nil {
		return "", err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, `INSERT INTO import_jobs(id,filename,format,raw_file) VALUES($1,$2,$3,$4)`, jobID, filename, format, raw); err != nil {
		return "", err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO outbox(event_id,job_id,payload) VALUES($1,$2,$3)`, eventID, jobID, payload); err != nil {
		return "", err
	}
	return jobID, tx.Commit(ctx)
}

func (s *Store) GetImport(ctx context.Context, jobID string) (ImportJob, error) {
	job := ImportJob{TraceIDs: []string{}}
	err := s.pool.QueryRow(ctx, `SELECT id,state,attempts,error,updated_at FROM import_jobs WHERE id=$1`, jobID).Scan(&job.ID, &job.State, &job.Attempts, &job.Error, &job.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return job, domain.ErrJobNotFound
	}
	if err != nil {
		return job, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id FROM traces WHERE job_id=$1 ORDER BY position`, jobID)
	if err != nil {
		return job, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return job, err
		}
		job.TraceIDs = append(job.TraceIDs, id)
	}
	return job, rows.Err()
}

func (s *Store) ImportSource(ctx context.Context, jobID string) (format string, raw []byte, err error) {
	err = s.pool.QueryRow(ctx, `SELECT format,raw_file FROM import_jobs WHERE id=$1`, jobID).Scan(&format, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		err = domain.ErrJobNotFound
	}
	return
}

func (s *Store) TryStart(ctx context.Context, jobID string, lease time.Duration) (domain.StartResult, error) {
	if lease <= 0 {
		return domain.StartResult{}, fmt.Errorf("lease timeout must be positive")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.StartResult{}, err
	}
	defer tx.Rollback(context.Background())
	var state domain.JobState
	var reason string
	var updated time.Time
	var now time.Time
	err = tx.QueryRow(ctx, `SELECT state,error,updated_at,clock_timestamp() FROM import_jobs WHERE id=$1 FOR UPDATE`, jobID).Scan(&state, &reason, &updated, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.StartResult{}, domain.ErrJobNotFound
	}
	if err != nil {
		return domain.StartResult{}, err
	}
	result := domain.StartResult{}
	switch {
	case state == domain.JobStateDone:
		result.Status = domain.StartAlreadyDone
	case state == domain.JobStateFailed:
		result.Status, result.FailureReason = domain.StartAlreadyFailed, reason
	case state == domain.JobStateProcessing && now.Sub(updated) < lease:
		result.Status = domain.StartBusy
	default:
		result.Status = domain.StartAcquired
		_, err = tx.Exec(ctx, `UPDATE import_jobs SET state='processing',attempts=attempts+1,updated_at=clock_timestamp() WHERE id=$1`, jobID)
		if err != nil {
			return result, err
		}
	}
	return result, tx.Commit(ctx)
}

func (s *Store) MarkDone(ctx context.Context, jobID string) error {
	// SaveImport already commits done with its data. This method is idempotent
	// for the worker's subsequent acknowledgement step.
	return s.transition(ctx, jobID, "done", "", 0)
}
func (s *Store) ScheduleRetry(ctx context.Context, jobID, reason string, attempts int) error {
	return s.transition(ctx, jobID, "queued", reason, attempts)
}
func (s *Store) MarkFailed(ctx context.Context, jobID, reason string, attempts int) error {
	return s.transition(ctx, jobID, "failed", reason, attempts)
}

func (s *Store) transition(ctx context.Context, id, state, reason string, attempts int) error {
	result, err := s.pool.Exec(ctx, `UPDATE import_jobs SET state=$2,error=$3,attempts=GREATEST(attempts,$4),updated_at=clock_timestamp()
	 WHERE id=$1 AND (state='processing' OR (state=$2 AND state IN ('done','failed')))`, id, state, reason, attempts)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		var exists bool
		if err = s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM import_jobs WHERE id=$1)`, id).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return domain.ErrJobNotFound
		}
		return domain.ErrConflict
	}
	return nil
}

func (s *Store) FetchUnpublished(ctx context.Context, limit int) ([]domain.OutboxEvent, error) {
	if limit <= 0 || limit > 1000 {
		return nil, fmt.Errorf("outbox batch must be 1..1000")
	}
	rows, err := s.pool.Query(ctx, `SELECT event_id,job_id,payload,created_at,published_at FROM outbox WHERE published_at IS NULL ORDER BY created_at,event_id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []domain.OutboxEvent{}
	for rows.Next() {
		var e domain.OutboxEvent
		if err = rows.Scan(&e.EventID, &e.JobID, &e.Payload, &e.CreatedAt, &e.PublishedAt); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func (s *Store) MarkPublished(ctx context.Context, eventID string, published time.Time) error {
	result, err := s.pool.Exec(ctx, `UPDATE outbox SET published_at=COALESCE(published_at,$2) WHERE event_id=$1`, eventID, published)
	if err == nil && result.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return err
}
