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

// StartStatus описывает результат попытки взять задание в работу.
type StartStatus string

const (
	// StartAcquired означает, что задание переведено в processing текущим воркером.
	StartAcquired StartStatus = "acquired"
	// StartAlreadyDone означает, что задание уже завершено (done) и повторно обрабатываться не должно.
	StartAlreadyDone StartStatus = "already_done"
	// StartAlreadyFailed означает, что задание уже записано как failed, но могло не дойти до DLQ.
	StartAlreadyFailed StartStatus = "already_failed"
	// StartBusy означает, что задание сейчас обрабатывается другим воркером с активным lease.
	StartBusy StartStatus = "busy"
)

// StartResult возвращает исход TryStart и сохранённую причину ошибки для StartAlreadyFailed.
type StartResult struct {
	Status        StartStatus
	FailureReason string
}

// JobStore управляет переходами состояний заданий и возвратом зависших задач по lease timeout.
// SQL-реализация принадлежит разработчику 1.
type JobStore interface {
	// TryStart атомарно переводит задание в processing, если оно в очереди
	// или истёк lease timeout. Для уже завершённых заданий возвращает
	// StartAlreadyDone или StartAlreadyFailed без повторного запуска обработки.
	TryStart(ctx context.Context, jobID string, leaseTimeout time.Duration) (StartResult, error)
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
