package main

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/broker"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/config"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/service"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/worker"
)

// importPipeline owns one broker session at a time. Reconnecting recreates the
// consumer and outbox publisher; PostgreSQL retains the jobs and their leases.
type importPipeline struct {
	store  *repository.Store
	cfg    config.Config
	logger *slog.Logger
	ready  atomic.Bool
}

func (p *importPipeline) Run(ctx context.Context) {
	defer p.ready.Store(false)
	for ctx.Err() == nil {
		connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		rmq, err := broker.ConnectContext(connectCtx, p.cfg.RabbitMQURL, p.cfg.RabbitMQQueue, p.cfg.RabbitMQDLQ, p.cfg.RabbitMQPrefetch)
		cancel()
		if err == nil {
			p.runSession(ctx, rmq)
			_ = rmq.Close()
		} else if ctx.Err() == nil {
			// Connection errors may contain credentials from the configured URL.
			p.logger.Warn("RabbitMQ connection unavailable; retrying")
		}
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (p *importPipeline) runSession(parent context.Context, rmq *broker.RabbitMQ) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	deliveries, err := rmq.Consume(ctx)
	if err != nil {
		p.logger.Warn("RabbitMQ consumer unavailable; reconnecting")
		return
	}
	pool := worker.NewPool(service.NewProcessor(service.PostgresStore{Store: p.store}), p.store, worker.Config{
		Concurrency: p.cfg.WorkerConcurrency, QueueSize: p.cfg.WorkerQueueSize,
		MaxAttempts: p.cfg.MaxRetryAttempts, RetryDelay: p.cfg.RetryDelay,
		LeaseTimeout: p.cfg.LeaseTimeout, Logger: p.logger,
	})
	outbox := broker.NewOutboxPublisher(p.store, rmq, p.cfg.OutboxPollPeriod, p.cfg.OutboxBatchSize, p.logger)
	workerDone, outboxDone := make(chan struct{}), make(chan struct{})
	go func() { defer close(workerDone); _ = pool.Run(ctx, deliveries) }()
	go func() { defer close(outboxDone); _ = outbox.Run(ctx) }()
	p.ready.Store(true)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
session:
	for {
		select {
		case <-ctx.Done():
			break session
		case <-workerDone:
			break session
		case <-ticker.C:
			if !rmq.Ready() {
				break session
			}
		}
	}
	p.ready.Store(false)
	cancel()
	// Join before replacing the session or closing the database on shutdown.
	<-workerDone
	<-outboxDone
}
