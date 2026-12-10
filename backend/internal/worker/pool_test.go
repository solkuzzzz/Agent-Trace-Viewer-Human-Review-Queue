package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

type fakeDelivery struct {
	mu            sync.Mutex
	body          []byte
	attempt       int
	acked         bool
	nacked        bool
	requeued      bool
	retried       bool
	nextAttempt   int
	deadLetter    bool
	dlqReason     string
	deadLetterErr error
	doneCh        chan struct{}
	once          sync.Once
}

func newFakeDelivery(jobID string, attempt int) *fakeDelivery {
	b, _ := json.Marshal(domain.ImportMessage{
		EventID:       "evt-" + jobID,
		JobID:         jobID,
		SchemaVersion: domain.ImportMessageSchemaVersion,
	})
	return &fakeDelivery{
		body:    b,
		attempt: attempt,
		doneCh:  make(chan struct{}),
	}
}

func (d *fakeDelivery) Body() []byte { return d.body }
func (d *fakeDelivery) Attempt() int { return d.attempt }

func (d *fakeDelivery) finish() {
	d.once.Do(func() { close(d.doneCh) })
}

func (d *fakeDelivery) Ack() error {
	d.mu.Lock()
	d.acked = true
	d.mu.Unlock()
	d.finish()
	return nil
}

func (d *fakeDelivery) Nack(requeue bool) error {
	d.mu.Lock()
	d.nacked = true
	d.requeued = requeue
	d.mu.Unlock()
	d.finish()
	return nil
}

func (d *fakeDelivery) Retry(_ context.Context, nextAttempt int) error {
	d.mu.Lock()
	d.retried = true
	d.nextAttempt = nextAttempt
	d.mu.Unlock()
	d.finish()
	return nil
}

func (d *fakeDelivery) DeadLetter(_ context.Context, reason string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.deadLetterErr != nil {
		return d.deadLetterErr
	}
	d.deadLetter = true
	d.dlqReason = reason
	d.finish()
	return nil
}

type memJobStore struct {
	mu               sync.Mutex
	states           map[string]domain.JobState
	errors           map[string]string
	markFailedErr    error
	scheduleRetryErr error
}

func newMemJobStore(ids ...string) *memJobStore {
	s := &memJobStore{
		states: make(map[string]domain.JobState),
		errors: make(map[string]string),
	}
	for _, id := range ids {
		s.states[id] = domain.JobStateQueued
	}
	return s
}

func (s *memJobStore) TryStart(_ context.Context, jobID string, _ time.Duration) (domain.StartResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.states[jobID]
	if !ok {
		return domain.StartResult{}, domain.ErrJobNotFound
	}
	if st == domain.JobStateDone {
		return domain.StartResult{Status: domain.StartAlreadyDone}, nil
	}
	if st == domain.JobStateFailed {
		return domain.StartResult{
			Status:        domain.StartAlreadyFailed,
			FailureReason: s.errors[jobID],
		}, nil
	}
	if st == domain.JobStateProcessing {
		return domain.StartResult{Status: domain.StartBusy}, nil
	}
	s.states[jobID] = domain.JobStateProcessing
	return domain.StartResult{Status: domain.StartAcquired}, nil
}

func (s *memJobStore) MarkDone(_ context.Context, jobID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[jobID] = domain.JobStateDone
	return nil
}

func (s *memJobStore) ScheduleRetry(_ context.Context, jobID string, reason string, _ int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.scheduleRetryErr != nil {
		return s.scheduleRetryErr
	}
	s.states[jobID] = domain.JobStateQueued
	s.errors[jobID] = reason
	return nil
}

func (s *memJobStore) MarkFailed(_ context.Context, jobID string, reason string, _ int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markFailedErr != nil {
		return s.markFailedErr
	}
	s.states[jobID] = domain.JobStateFailed
	s.errors[jobID] = reason
	return nil
}

type funcProcessor func(ctx context.Context, jobID string) error

func (f funcProcessor) Process(ctx context.Context, jobID string) error {
	return f(ctx, jobID)
}

func TestPoolProcessesConcurrently(t *testing.T) {
	store := newMemJobStore("j1", "j2", "j3", "j4")

	var active atomic.Int32
	var maxActive atomic.Int32
	bothStarted := make(chan struct{})
	var startedCount atomic.Int32

	proc := funcProcessor(func(ctx context.Context, jobID string) error {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		if startedCount.Add(1) == 2 {
			close(bothStarted)
		}
		select {
		case <-bothStarted:
		case <-time.After(2 * time.Second):
			return errors.New("expected concurrent execution")
		}
		active.Add(-1)
		return nil
	})

	pool := NewPool(proc, store, Config{
		Concurrency: 4,
		QueueSize:   8,
		MaxAttempts: 3,
		RetryDelay:  5 * time.Millisecond,
	})

	deliveries := make(chan Delivery, 4)
	d1 := newFakeDelivery("j1", 1)
	d2 := newFakeDelivery("j2", 1)
	d3 := newFakeDelivery("j3", 1)
	d4 := newFakeDelivery("j4", 1)
	deliveries <- d1
	deliveries <- d2
	deliveries <- d3
	deliveries <- d4
	close(deliveries)

	if err := pool.Run(context.Background(), deliveries); err != nil {
		t.Fatalf("pool.Run error: %v", err)
	}

	if maxActive.Load() < 2 {
		t.Fatalf("expected >= 2 concurrent workers, got %d", maxActive.Load())
	}
	for _, d := range []*fakeDelivery{d1, d2, d3, d4} {
		if !d.acked {
			t.Fatalf("expected delivery to be acked")
		}
	}
}

func TestPoolIdempotentDuplicateDelivery(t *testing.T) {
	store := newMemJobStore("j1")
	store.states["j1"] = domain.JobStateDone

	var called atomic.Int32
	proc := funcProcessor(func(_ context.Context, _ string) error {
		called.Add(1)
		return nil
	})

	pool := NewPool(proc, store, Config{Concurrency: 2})
	deliveries := make(chan Delivery, 1)
	d := newFakeDelivery("j1", 1)
	deliveries <- d
	close(deliveries)

	_ = pool.Run(context.Background(), deliveries)

	if called.Load() != 0 {
		t.Fatalf("expected processor not to run for completed job, ran %d times", called.Load())
	}
	if !d.acked {
		t.Fatalf("expected duplicate delivery of done job to be acked")
	}
}

func TestPoolPermanentInvalidFormatGoesToDLQWithoutRetry(t *testing.T) {
	store := newMemJobStore("bad", "good")

	proc := funcProcessor(func(_ context.Context, jobID string) error {
		if jobID == "bad" {
			return fmt.Errorf("%w: missing span id", domain.ErrInvalidFormat)
		}
		return nil
	})

	pool := NewPool(proc, store, Config{
		Concurrency: 2,
		MaxAttempts: 3,
		RetryDelay:  5 * time.Millisecond,
	})

	deliveries := make(chan Delivery, 2)
	dBad := newFakeDelivery("bad", 1)
	dGood := newFakeDelivery("good", 1)
	deliveries <- dBad
	deliveries <- dGood
	close(deliveries)

	_ = pool.Run(context.Background(), deliveries)

	if !dBad.deadLetter || dBad.retried {
		t.Fatalf("expected invalid format to dead-letter without retry; dlq=%v retried=%v", dBad.deadLetter, dBad.retried)
	}
	if !dGood.acked {
		t.Fatalf("expected valid job not to be blocked by invalid job")
	}
	if store.states["bad"] != domain.JobStateFailed {
		t.Fatalf("expected bad job state=failed, got %s", store.states["bad"])
	}
}

func TestPoolTemporaryErrorRetriesThenDLQ(t *testing.T) {
	store := newMemJobStore("j1")
	proc := funcProcessor(func(_ context.Context, _ string) error {
		return errors.New("transient db timeout")
	})

	pool := NewPool(proc, store, Config{
		Concurrency: 1,
		MaxAttempts: 3,
		RetryDelay:  5 * time.Millisecond,
	})

	// Попытка 1 -> повторная отправка с attempt=2
	deliveries := make(chan Delivery, 1)
	d1 := newFakeDelivery("j1", 1)
	deliveries <- d1
	close(deliveries)
	_ = pool.Run(context.Background(), deliveries)

	if !d1.retried || d1.nextAttempt != 2 {
		t.Fatalf("expected retry with attempt=2, got retried=%v next=%d", d1.retried, d1.nextAttempt)
	}

	// Попытка 3 (лимит исчерпан) -> DLQ и статус failed
	deliveries3 := make(chan Delivery, 1)
	d3 := newFakeDelivery("j1", 3)
	deliveries3 <- d3
	close(deliveries3)
	_ = pool.Run(context.Background(), deliveries3)

	if !d3.deadLetter || store.states["j1"] != domain.JobStateFailed {
		t.Fatalf("expected DLQ and failed state after max attempts, dlq=%v state=%s", d3.deadLetter, store.states["j1"])
	}
}

func TestPoolGracefulShutdownOnCancel(t *testing.T) {
	store := newMemJobStore("j1")
	started := make(chan struct{})

	proc := funcProcessor(func(ctx context.Context, _ string) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})

	pool := NewPool(proc, store, Config{Concurrency: 1})
	ctx, cancel := context.WithCancel(context.Background())

	deliveries := make(chan Delivery, 1)
	d := newFakeDelivery("j1", 1)
	deliveries <- d

	done := make(chan error, 1)
	go func() {
		done <- pool.Run(ctx, deliveries)
	}()

	<-started
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected Run error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pool did not shut down cleanly on context cancel")
	}

	if !d.nacked || !d.requeued {
		t.Fatalf("expected interrupted delivery to be nacked with requeue=true")
	}
}

func TestPoolMarkFailedErrorPreventsDLQAndAck(t *testing.T) {
	store := newMemJobStore("j1")
	store.markFailedErr = errors.New("db unavailable")

	var notifiedFailed atomic.Bool
	proc := funcProcessor(func(_ context.Context, _ string) error {
		return fmt.Errorf("%w: bad json", domain.ErrInvalidFormat)
	})

	pool := NewPool(proc, store, Config{
		Concurrency: 1,
		RetryDelay:  5 * time.Millisecond,
		OnJobUpdated: func(_ context.Context, _ string, state domain.JobState) {
			if state == domain.JobStateFailed {
				notifiedFailed.Store(true)
			}
		},
	})

	deliveries := make(chan Delivery, 1)
	d := newFakeDelivery("j1", 1)
	deliveries <- d
	close(deliveries)

	_ = pool.Run(context.Background(), deliveries)

	if d.acked || d.deadLetter {
		t.Fatalf("expected no ack and no DLQ when MarkFailed fails; acked=%v dlq=%v", d.acked, d.deadLetter)
	}
	if !d.nacked || !d.requeued {
		t.Fatalf("expected delivery to be nacked with requeue=true")
	}
	if notifiedFailed.Load() {
		t.Fatalf("expected OnJobUpdated(failed) not to be called when MarkFailed fails")
	}
}

func TestPoolScheduleRetryErrorPreventsRetryPublish(t *testing.T) {
	store := newMemJobStore("j1")
	store.scheduleRetryErr = errors.New("db unavailable")

	proc := funcProcessor(func(_ context.Context, _ string) error {
		return errors.New("transient error")
	})

	pool := NewPool(proc, store, Config{
		Concurrency: 1,
		MaxAttempts: 3,
		RetryDelay:  5 * time.Millisecond,
	})

	deliveries := make(chan Delivery, 1)
	d := newFakeDelivery("j1", 1)
	deliveries <- d
	close(deliveries)

	_ = pool.Run(context.Background(), deliveries)

	if d.retried {
		t.Fatalf("expected Retry not to be published when ScheduleRetry fails")
	}
	if !d.nacked || !d.requeued {
		t.Fatalf("expected delivery to be nacked with requeue=true")
	}
}

func TestPoolDeadLetterFailureRequeuesAndRecoversWithoutRerunningParser(t *testing.T) {
	store := newMemJobStore("j1")

	var procCalls atomic.Int32
	proc := funcProcessor(func(_ context.Context, _ string) error {
		procCalls.Add(1)
		return fmt.Errorf("%w: corrupt span", domain.ErrInvalidFormat)
	})

	pool := NewPool(proc, store, Config{
		Concurrency: 1,
		RetryDelay:  5 * time.Millisecond,
	})

	// Первая доставка: MarkFailed успешен, но DeadLetter падает -> Nack(true).
	deliveries1 := make(chan Delivery, 1)
	d1 := newFakeDelivery("j1", 1)
	d1.deadLetterErr = errors.New("dlq publish error")
	deliveries1 <- d1
	close(deliveries1)
	_ = pool.Run(context.Background(), deliveries1)

	if !d1.nacked || !d1.requeued || d1.deadLetter {
		t.Fatalf("expected requeue when DLQ publish fails; nacked=%v requeued=%v dlq=%v", d1.nacked, d1.requeued, d1.deadLetter)
	}
	if store.states["j1"] != domain.JobStateFailed {
		t.Fatalf("expected job to stay failed in DB, got %s", store.states["j1"])
	}

	// Повторная доставка уже failed-задания: парсер НЕ вызывается повторно, сообщение уходит в DLQ.
	deliveries2 := make(chan Delivery, 1)
	d2 := newFakeDelivery("j1", 1)
	deliveries2 <- d2
	close(deliveries2)
	_ = pool.Run(context.Background(), deliveries2)

	if procCalls.Load() != 1 {
		t.Fatalf("expected parser to run only once, ran %d times", procCalls.Load())
	}
	if !d2.deadLetter {
		t.Fatalf("expected redelivered failed job to be sent to DLQ")
	}
}

func TestPoolMalformedMessageDeadLetterFailureRequeues(t *testing.T) {
	store := newMemJobStore()
	pool := NewPool(funcProcessor(func(_ context.Context, _ string) error { return nil }), store, Config{
		Concurrency: 1,
		RetryDelay:  5 * time.Millisecond,
	})

	deliveries := make(chan Delivery, 1)
	d := &fakeDelivery{
		body:          []byte("{bad json"),
		attempt:       1,
		deadLetterErr: errors.New("dlq down"),
		doneCh:        make(chan struct{}),
	}
	deliveries <- d
	close(deliveries)

	_ = pool.Run(context.Background(), deliveries)

	if !d.nacked || !d.requeued {
		t.Fatalf("expected malformed delivery to be requeued when DLQ publish fails")
	}
}

func TestPoolMissingJobIsDeadLettered(t *testing.T) {
	pool := NewPool(funcProcessor(func(context.Context, string) error { t.Fatal("processor called for missing job"); return nil }), newMemJobStore(), Config{RetryDelay: time.Millisecond})
	d := newFakeDelivery("missing", 1)
	pool.handleDelivery(context.Background(), 1, d)
	if !d.deadLetter || d.nacked {
		t.Fatal("missing job must go to DLQ rather than an infinite requeue")
	}
}

func TestPoolRejectsUnsupportedSchema(t *testing.T) {
	pool := NewPool(funcProcessor(func(context.Context, string) error { t.Fatal("processor called for unsupported schema"); return nil }), newMemJobStore("j1"), Config{})
	d := newFakeDelivery("j1", 1)
	d.body = []byte(`{"eventId":"e1","jobId":"j1","schemaVersion":2}`)
	pool.handleDelivery(context.Background(), 1, d)
	if !d.deadLetter {
		t.Fatal("unsupported schema must go to DLQ")
	}
}
