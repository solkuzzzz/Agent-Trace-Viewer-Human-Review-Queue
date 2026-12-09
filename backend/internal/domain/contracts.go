package domain

import (
	"context"
	"errors"
	"time"
)

const ImportMessageSchemaVersion = 1

// JobState описывает состояние жизненного цикла асинхронного задания импорта трейса.
type JobState string

const (
	JobStateQueued     JobState = "queued"
	JobStateProcessing JobState = "processing"
	JobStateDone       JobState = "done"
	JobStateFailed     JobState = "failed"
)

var (
	// ErrInvalidFormat означает постоянную ошибку формата входных данных, которую не нужно повторять.
	ErrInvalidFormat = errors.New("invalid trace format")
	// ErrJobNotFound означает, что указанное задание импорта не найдено в хранилище.
	ErrJobNotFound = errors.New("import job not found")
)

// ImportMessage — JSON-сообщение, публикуемое в очередь RabbitMQ `trace.import`.
type ImportMessage struct {
	EventID       string `json:"eventId"`
	JobID         string `json:"jobId"`
	SchemaVersion int    `json:"schemaVersion"`
}

// ImportJob хранит состояние задания из БД, необходимое асинхронному конвейеру.
type ImportJob struct {
	JobID     string
	State     JobState
	Attempts  int
	Error     string
	UpdatedAt time.Time
}

// OutboxEvent представляет неопубликованную запись в транзакционной таблице outbox.
type OutboxEvent struct {
	EventID     string
	JobID       string
	Payload     []byte
	CreatedAt   time.Time
	PublishedAt *time.Time
}

// ImportProcessor разбирает и атомарно сохраняет импортируемый трейс.
// Реализуется разработчиком 1 и вызывается конкурентно из Worker Pool.
type ImportProcessor interface {
	Process(ctx context.Context, jobID string) error
}

// JobStore управляет переходами состояний заданий и возвратом зависших задач по lease timeout.
// SQL-реализация принадлежит разработчику 1.
type JobStore interface {
	// TryStart атомарно переводит задание в processing, если оно в очереди
	// или истёк lease timeout. Возвращает alreadyDone=true для уже завершённых
	// заданий, чтобы повторные доставки безопасно пропускались.
	TryStart(ctx context.Context, jobID string, leaseTimeout time.Duration) (started bool, alreadyDone bool, err error)
	MarkDone(ctx context.Context, jobID string) error
	ScheduleRetry(ctx context.Context, jobID string, reason string, attempts int) error
	MarkFailed(ctx context.Context, jobID string, reason string, attempts int) error
}

// OutboxStore читает неопубликованные события outbox и отмечает их после подтверждения брокера.
// SQL-реализация принадлежит разработчику 1.
type OutboxStore interface {
	FetchUnpublished(ctx context.Context, limit int) ([]OutboxEvent, error)
	MarkPublished(ctx context.Context, eventID string, publishedAt time.Time) error
}
