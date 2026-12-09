package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

// Delivery абстрагирует доставку сообщения от брокера для удобства тестирования.
type Delivery interface {
	Body() []byte
	Attempt() int
	Ack() error
	Nack(requeue bool) error
	Retry(ctx context.Context, nextAttempt int) error
	DeadLetter(ctx context.Context, reason string) error
}

// Config задаёт настройки Worker Pool.
type Config struct {
	Concurrency  int
	QueueSize    int
	MaxAttempts  int
	RetryDelay   time.Duration
	LeaseTimeout time.Duration
	Logger       *slog.Logger
	OnJobUpdated func(ctx context.Context, jobID string, state domain.JobState)
}

// Pool распределяет доставки от брокера между ограниченным пулом горутин-воркеров.
type Pool struct {
	processor domain.ImportProcessor
	jobs      domain.JobStore
	cfg       Config
}

// NewPool создаёт Worker Pool со значениями по умолчанию.
func NewPool(processor domain.ImportProcessor, jobs domain.JobStore, cfg Config) *Pool {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = cfg.Concurrency * 2
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 2 * time.Second
	}
	if cfg.LeaseTimeout <= 0 {
		cfg.LeaseTimeout = 2 * time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &Pool{
		processor: processor,
		jobs:      jobs,
		cfg:       cfg,
	}
}

// Run запускает диспетчер и горутины-воркеры и ждёт отмены ctx или закрытия deliveries,
// корректно завершая текущие задачи перед выходом.
func (p *Pool) Run(ctx context.Context, deliveries <-chan Delivery) error {
	ch := make(chan Delivery, p.cfg.QueueSize)

	var wg sync.WaitGroup
	for i := range p.cfg.Concurrency {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			p.runWorker(ctx, workerID, ch)
		}(i + 1)
	}

	// Единый диспетчер: читает доставки от брокера и передаёт их в буферизованный канал.
	// При отмене ctx сразу прекращает приём новых доставок.
dispatchLoop:
	for {
		select {
		case <-ctx.Done():
			break dispatchLoop
		case d, ok := <-deliveries:
			if !ok {
				break dispatchLoop
			}
			select {
			case ch <- d:
			case <-ctx.Done():
				// Возвращаем неначатую доставку обратно в брокер при остановке сервиса.
				_ = d.Nack(true)
				break dispatchLoop
			}
		}
	}

	close(ch)
	wg.Wait()
	return nil
}

func (p *Pool) runWorker(ctx context.Context, workerID int, ch <-chan Delivery) {
	for d := range ch {
		p.handleDelivery(ctx, workerID, d)
	}
}

func (p *Pool) handleDelivery(ctx context.Context, workerID int, d Delivery) {
	var msg domain.ImportMessage
	if err := json.Unmarshal(d.Body(), &msg); err != nil || msg.JobID == "" {
		reason := "malformed import message"
		if err != nil {
			reason = fmt.Sprintf("malformed import message: %v", err)
		}
		p.cfg.Logger.Warn("invalid broker message", "worker", workerID, "reason", reason)
		_ = d.DeadLetter(ctx, reason)
		return
	}

	started, alreadyDone, err := p.jobs.TryStart(ctx, msg.JobID, p.cfg.LeaseTimeout)
	if err != nil {
		p.cfg.Logger.Error("failed to acquire job lease", "worker", workerID, "jobId", msg.JobID, "err", err)
		_ = d.Nack(true)
		return
	}
	if alreadyDone {
		p.cfg.Logger.Info("skipping already completed job", "worker", workerID, "jobId", msg.JobID)
		_ = d.Ack()
		return
	}
	if !started {
		p.cfg.Logger.Debug("job lease held by another worker", "worker", workerID, "jobId", msg.JobID)
		_ = d.Nack(true)
		return
	}

	p.notify(ctx, msg.JobID, domain.JobStateProcessing)

	attempt := d.Attempt()
	if attempt <= 0 {
		attempt = 1
	}

	err = p.processor.Process(ctx, msg.JobID)
	if err == nil {
		if markErr := p.jobs.MarkDone(ctx, msg.JobID); markErr != nil {
			p.cfg.Logger.Error("failed to mark job done", "worker", workerID, "jobId", msg.JobID, "err", markErr)
			_ = d.Nack(true)
			return
		}
		_ = d.Ack()
		p.notify(ctx, msg.JobID, domain.JobStateDone)
		return
	}

	// Ошибки формата и отсутствующие задания не повторяются и не блокируют очередь.
	if errors.Is(err, domain.ErrInvalidFormat) || errors.Is(err, domain.ErrJobNotFound) {
		p.cfg.Logger.Warn("permanent import failure", "worker", workerID, "jobId", msg.JobID, "err", err)
		_ = p.jobs.MarkFailed(ctx, msg.JobID, err.Error(), attempt)
		_ = d.DeadLetter(ctx, err.Error())
		p.notify(ctx, msg.JobID, domain.JobStateFailed)
		return
	}

	// При остановке сервиса возвращаем задачу в очередь, не расходуя лимит попыток.
	if ctx.Err() != nil {
		_ = d.Nack(true)
		return
	}

	if attempt < p.cfg.MaxAttempts {
		p.cfg.Logger.Warn("temporary import error, scheduling retry",
			"worker", workerID, "jobId", msg.JobID, "attempt", attempt, "err", err)
		_ = p.jobs.ScheduleRetry(ctx, msg.JobID, err.Error(), attempt)

		timer := time.NewTimer(p.cfg.RetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = d.Nack(true)
			return
		case <-timer.C:
		}

		if retryErr := d.Retry(ctx, attempt+1); retryErr != nil {
			p.cfg.Logger.Error("failed to requeue retry", "worker", workerID, "jobId", msg.JobID, "err", retryErr)
			_ = d.Nack(true)
		}
		return
	}

	p.cfg.Logger.Error("retry budget exhausted, sending to DLQ",
		"worker", workerID, "jobId", msg.JobID, "attempts", attempt, "err", err)
	_ = p.jobs.MarkFailed(ctx, msg.JobID, err.Error(), attempt)
	_ = d.DeadLetter(ctx, err.Error())
	p.notify(ctx, msg.JobID, domain.JobStateFailed)
}

func (p *Pool) notify(ctx context.Context, jobID string, state domain.JobState) {
	if p.cfg.OnJobUpdated != nil {
		p.cfg.OnJobUpdated(ctx, jobID, state)
	}
}
