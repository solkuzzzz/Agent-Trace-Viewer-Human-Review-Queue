// Package service connects trace parsing to the existing atomic import storage.
package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/parser"
)

// Store exposes only operations needed by the processor. Job leases, retries,
// acknowledgements and state failure transitions remain owned by the worker.
type Store interface {
	State(context.Context, string) (domain.JobState, error)
	ImportSource(context.Context, string) (string, []byte, error)
	SaveImport(context.Context, string, []domain.ImportedTrace) error
}

type Processor struct{ store Store }

var _ domain.ImportProcessor = (*Processor)(nil)

func NewProcessor(store Store) *Processor { return &Processor{store: store} }

func (p *Processor) Process(ctx context.Context, jobID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	state, err := p.store.State(ctx, jobID)
	if err != nil {
		return fmt.Errorf("read import state: %w", err)
	}
	if state == domain.JobStateDone {
		return nil
	}
	if state != domain.JobStateProcessing {
		return fmt.Errorf("job %q is %q, expected processing", jobID, state)
	}
	format, raw, err := p.store.ImportSource(ctx, jobID)
	if err != nil {
		return fmt.Errorf("read import source: %w", err)
	}
	items, err := parser.Parse(ctx, raw, format)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	err = p.store.SaveImport(ctx, jobID, items)
	if errors.Is(err, domain.ErrConflict) {
		// Storage uses ErrConflict both for duplicate data and invalid job state.
		// A changed state/failed state read is not proof of permanently bad input.
		state, stateErr := p.store.State(ctx, jobID)
		if stateErr != nil {
			return fmt.Errorf("recheck import state after conflict: %w", stateErr)
		}
		if state == domain.JobStateDone {
			return nil
		}
		if state == domain.JobStateProcessing {
			return fmt.Errorf("%w: trace identifier conflict: %w", domain.ErrInvalidFormat, err)
		}
	}
	if err != nil {
		return fmt.Errorf("save import: %w", err)
	}
	return nil
}
