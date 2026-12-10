package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
)

// PostgresStore adapts the existing repository without modifying its contracts.
type PostgresStore struct{ *repository.Store }

var _ Store = PostgresStore{}

func (s PostgresStore) State(ctx context.Context, jobID string) (domain.JobState, error) {
	job, err := s.GetImport(ctx, jobID)
	return job.State, err
}

func (s PostgresStore) SaveImport(ctx context.Context, jobID string, items []domain.ImportedTrace) error {
	return classifyInputError(s.Store.SaveImport(ctx, jobID, items))
}

// Some syntactically valid JSON cannot be stored as PostgreSQL JSONB, e.g.
// escaped NUL, unpaired surrogates or out-of-range numeric literals. Retrying
// these records cannot fix them. Connectivity/transaction errors stay retryable.
func classifyInputError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "22P02", "22P05", "22003", "22021":
			return fmt.Errorf("%w: JSON is unsupported by PostgreSQL (%s)", domain.ErrInvalidFormat, pgErr.Code)
		}
	}
	return err
}
