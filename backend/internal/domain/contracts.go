package domain

import (
	"context"
	"errors"
	"time"
)

const ImportMessageSchemaVersion = 1

// JobState represents the lifecycle state of an asynchronous trace import job.
type JobState string

const (
	JobStateQueued     JobState = "queued"
	JobStateProcessing JobState = "processing"
	JobStateDone       JobState = "done"
	JobStateFailed     JobState = "failed"
)

var (
	// ErrInvalidFormat indicates a permanent input format error that must not be retried.
	ErrInvalidFormat = errors.New("invalid trace format")
	// ErrJobNotFound indicates the referenced import job does not exist in storage.
	ErrJobNotFound = errors.New("import job not found")
)

// ImportMessage is the JSON payload published to RabbitMQ queue `trace.import`.
type ImportMessage struct {
	EventID       string `json:"eventId"`
	JobID         string `json:"jobId"`
	SchemaVersion int    `json:"schemaVersion"`
}

// ImportJob captures persisted job state needed by the async worker pipeline.
type ImportJob struct {
	JobID     string
	State     JobState
	Attempts  int
	Error     string
	UpdatedAt time.Time
}

// OutboxEvent represents an unpublished transactional outbox row.
type OutboxEvent struct {
	EventID     string
	JobID       string
	Payload     []byte
	CreatedAt   time.Time
	PublishedAt *time.Time
}

// ImportProcessor parses and persists a trace import job atomically.
// Implemented by Developer 1; invoked concurrently by the Worker Pool.
type ImportProcessor interface {
	Process(ctx context.Context, jobID string) error
}

// JobStore manages import job state transitions and lease recovery.
// SQL implementation belongs to Developer 1.
type JobStore interface {
	// TryStart atomically transitions a job to processing if it is queued,
	// or if its processing lease has expired. Returns alreadyDone=true when
	// the job is already completed so duplicate deliveries are safely skipped.
	TryStart(ctx context.Context, jobID string, leaseTimeout time.Duration) (started bool, alreadyDone bool, err error)
	MarkDone(ctx context.Context, jobID string) error
	ScheduleRetry(ctx context.Context, jobID string, reason string, attempts int) error
	MarkFailed(ctx context.Context, jobID string, reason string, attempts int) error
}

// OutboxStore reads unpublished outbox events and marks them published after broker confirm.
// SQL implementation belongs to Developer 1.
type OutboxStore interface {
	FetchUnpublished(ctx context.Context, limit int) ([]OutboxEvent, error)
	MarkPublished(ctx context.Context, eventID string, publishedAt time.Time) error
}
