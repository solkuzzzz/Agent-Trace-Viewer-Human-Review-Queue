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
	if err := json.Unmarshal(d.Body(), &msg); err != nil || msg.JobID == "" || msg.EventID == "" || msg.SchemaVersion != domain.ImportMessageSchemaVersion {
		reason := "malformed import message"
		if err != nil {
			reason = fmt.Sprintf("malformed import message: %v", err)
		}
		p.cfg.Logger.Warn("invalid broker message", "worker", workerID, "reason", reason)
		p.sendToDLQ(ctx, workerID, "", d, reason)
		return
	}

	startRes, err := p.jobs.TryStart(ctx, msg.JobID, p.cfg.LeaseTimeout)
	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			p.sendToDLQ(ctx, workerID, msg.JobID, d, err.Error())
			return
		}
		p.cfg.Logger.Error("failed to acquire job lease", "worker", workerID, "jobId", msg.JobID, "err", err)
		p.requeueWithDelay(ctx, d)
		return
	}
	switch startRes.Status {
	case domain.StartAlreadyDone:
		p.cfg.Logger.Info("skipping already completed job", "worker", workerID, "jobId", msg.JobID)
		_ = d.Ack()
		return
	case domain.StartAlreadyFailed:
		// Задание уже зафиксировано в БД как failed (например, при прошлом сбое отправки в DLQ).
		// Повторно парсер не запускаем — доводим сообщение до DLQ.
		reason := startRes.FailureReason
		if reason == "" {
			reason = "job previously marked failed"
		}
		p.cfg.Logger.Warn("retrying DLQ delivery for already failed job", "worker", workerID, "jobId", msg.JobID)
		p.sendToDLQ(ctx, workerID, msg.JobID, d, reason)
		return
	case domain.StartBusy:
		p.cfg.Logger.Debug("job lease held by another worker", "worker", workerID, "jobId", msg.JobID)
		p.requeueWithDelay(ctx, d)
		return
	case domain.StartAcquired:
		p.notify(ctx, msg.JobID, domain.JobStateProcessing)
	default:
		p.cfg.Logger.Error("unexpected start status", "worker", workerID, "jobId", msg.JobID, "status", startRes.Status)
		_ = d.Nack(true)
		return
	}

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
		p.failAndDeadLetter(ctx, workerID, d, msg.JobID, err.Error(), attempt)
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
		if schedErr := p.jobs.ScheduleRetry(ctx, msg.JobID, err.Error(), attempt); schedErr != nil {
			p.cfg.Logger.Error("failed to schedule retry in db", "worker", workerID, "jobId", msg.JobID, "err", schedErr)
			p.requeueWithDelay(ctx, d)
			return
		}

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
	p.failAndDeadLetter(ctx, workerID, d, msg.JobID, err.Error(), attempt)
}

func (p *Pool) failAndDeadLetter(ctx context.Context, workerID int, d Delivery, jobID, reason string, attempt int) {
	if err := p.jobs.MarkFailed(ctx, jobID, reason, attempt); err != nil {
		p.cfg.Logger.Error("failed to mark job failed", "worker", workerID, "jobId", jobID, "err", err)
		p.requeueWithDelay(ctx, d)
		return
	}
	p.notify(ctx, jobID, domain.JobStateFailed)
	p.sendToDLQ(ctx, workerID, jobID, d, reason)
}

func (p *Pool) sendToDLQ(ctx context.Context, workerID int, jobID string, d Delivery, reason string) {
	if err := d.DeadLetter(ctx, reason); err != nil {
		p.cfg.Logger.Error("failed to publish message to DLQ", "worker", workerID, "jobId", jobID, "err", err)
		p.requeueWithDelay(ctx, d)
	}
}

func (p *Pool) requeueWithDelay(ctx context.Context, d Delivery) {
	timer := time.NewTimer(p.cfg.RetryDelay)
	select {
	case <-ctx.Done():
		timer.Stop()
	case <-timer.C:
	}
	_ = d.Nack(true)
}

func (p *Pool) notify(ctx context.Context, jobID string, state domain.JobState) {
	if p.cfg.OnJobUpdated != nil {
		p.cfg.OnJobUpdated(ctx, jobID, state)
	}
}
