package broker

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

// OutboxPublisher polls unpublished outbox rows and publishes them to RabbitMQ
// with publisher confirms, marking rows published only after confirmation.
type OutboxPublisher struct {
	store      domain.OutboxStore
	publisher  Publisher
	pollPeriod time.Duration
	batchSize  int
	logger     *slog.Logger
}

// NewOutboxPublisher constructs an OutboxPublisher with safe defaults.
func NewOutboxPublisher(
	store domain.OutboxStore,
	publisher Publisher,
	pollPeriod time.Duration,
	batchSize int,
	logger *slog.Logger,
) *OutboxPublisher {
	if pollPeriod <= 0 {
		pollPeriod = 500 * time.Millisecond
	}
	if batchSize <= 0 {
		batchSize = 50
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &OutboxPublisher{
		store:      store,
		publisher:  publisher,
		pollPeriod: pollPeriod,
		batchSize:  batchSize,
		logger:     logger,
	}
}

// Run polls the outbox periodically until ctx is cancelled.
func (p *OutboxPublisher) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.pollPeriod)
	defer ticker.Stop()

	// Flush immediately on startup before waiting for the first tick.
	p.FlushOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			p.FlushOnce(ctx)
		}
	}
}

// FlushOnce fetches a batch of unpublished events and publishes them.
func (p *OutboxPublisher) FlushOnce(ctx context.Context) {
	events, err := p.store.FetchUnpublished(ctx, p.batchSize)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Error("fetch unpublished outbox events failed", "err", err)
		}
		return
	}

	for _, ev := range events {
		if ctx.Err() != nil {
			return
		}

		payload := ev.Payload
		if len(payload) == 0 {
			b, err := json.Marshal(domain.ImportMessage{
				EventID:       ev.EventID,
				JobID:         ev.JobID,
				SchemaVersion: domain.ImportMessageSchemaVersion,
			})
			if err != nil {
				p.logger.Error("marshal outbox import message failed", "eventId", ev.EventID, "err", err)
				continue
			}
			payload = b
		}

		if err := p.publisher.Publish(ctx, payload, nil); err != nil {
			p.logger.Warn("publish outbox event failed, will retry", "eventId", ev.EventID, "jobId", ev.JobID, "err", err)
			return
		}

		if err := p.store.MarkPublished(ctx, ev.EventID, time.Now().UTC()); err != nil {
			p.logger.Error("mark outbox event published failed", "eventId", ev.EventID, "err", err)
			return
		}
	}
}
