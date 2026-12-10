package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/worker"
)

type integrationJobStore struct {
	mu     sync.Mutex
	states map[string]domain.JobState
	errors map[string]string
	doneCh chan string
}

func newIntegrationJobStore(ids ...string) *integrationJobStore {
	s := &integrationJobStore{
		states: make(map[string]domain.JobState),
		errors: make(map[string]string),
		doneCh: make(chan string, 32),
	}
	for _, id := range ids {
		s.states[id] = domain.JobStateQueued
	}
	return s
}

func (s *integrationJobStore) TryStart(_ context.Context, jobID string, _ time.Duration) (domain.StartResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.states[jobID]
	if !ok {
		return domain.StartResult{}, domain.ErrJobNotFound
	}
	switch st {
	case domain.JobStateDone:
		return domain.StartResult{Status: domain.StartAlreadyDone}, nil
	case domain.JobStateFailed:
		return domain.StartResult{Status: domain.StartAlreadyFailed, FailureReason: s.errors[jobID]}, nil
	case domain.JobStateProcessing:
		return domain.StartResult{Status: domain.StartBusy}, nil
	default:
		s.states[jobID] = domain.JobStateProcessing
		return domain.StartResult{Status: domain.StartAcquired}, nil
	}
}

func (s *integrationJobStore) MarkDone(_ context.Context, jobID string) error {
	s.mu.Lock()
	s.states[jobID] = domain.JobStateDone
	s.mu.Unlock()
	s.doneCh <- jobID
	return nil
}

func (s *integrationJobStore) ScheduleRetry(_ context.Context, jobID string, reason string, _ int) error {
	s.mu.Lock()
	s.states[jobID] = domain.JobStateQueued
	s.errors[jobID] = reason
	s.mu.Unlock()
	return nil
}

func (s *integrationJobStore) MarkFailed(_ context.Context, jobID string, reason string, _ int) error {
	s.mu.Lock()
	s.states[jobID] = domain.JobStateFailed
	s.errors[jobID] = reason
	s.mu.Unlock()
	s.doneCh <- jobID
	return nil
}

func (s *integrationJobStore) State(jobID string) domain.JobState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.states[jobID]
}

type integrationProcessor func(ctx context.Context, jobID string) error

func (f integrationProcessor) Process(ctx context.Context, jobID string) error {
	return f(ctx, jobID)
}

func connectIntegrationRabbitMQ(t *testing.T) (*RabbitMQ, string, string) {
	t.Helper()
	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		t.Skip("RABBITMQ_URL не задан; интеграционный тест RabbitMQ пропущен")
	}

	suffix := time.Now().UnixNano()
	queue := fmt.Sprintf("trace.import.it.%d", suffix)
	dlq := queue + ".dlq"

	rmq, err := Connect(url, queue, dlq, 8)
	if err != nil {
		t.Fatalf("не удалось подключиться к RabbitMQ (%s): %v", url, err)
	}

	t.Cleanup(func() {
		// Удаляем временные очереди после завершения теста.
		if ch, err := rmq.conn.Channel(); err == nil {
			_, _ = ch.QueueDelete(queue, false, false, false)
			_, _ = ch.QueueDelete(dlq, false, false, false)
			_ = ch.Close()
		}
		_ = rmq.Close()
	})

	return rmq, queue, dlq
}

func readOneFromQueue(t *testing.T, rmq *RabbitMQ, queueName string, timeout time.Duration) amqp.Delivery {
	t.Helper()
	ch, err := rmq.conn.Channel()
	if err != nil {
		t.Fatalf("open channel to inspect %q: %v", queueName, err)
	}
	defer func() { _ = ch.Close() }()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		msg, ok, err := ch.Get(queueName, true)
		if err != nil {
			t.Fatalf("get from %q: %v", queueName, err)
		}
		if ok {
			return msg
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for message in queue %q", queueName)
	return amqp.Delivery{}
}

func TestRabbitMQIntegrationOutboxAndWorkerPoolConcurrent(t *testing.T) {
	rmq, _, _ := connectIntegrationRabbitMQ(t)

	jobIDs := []string{"it-j1", "it-j2", "it-j3", "it-j4"}
	outbox := &memOutboxStore{}
	for _, id := range jobIDs {
		outbox.events = append(outbox.events, domain.OutboxEvent{
			EventID:   "evt-" + id,
			JobID:     id,
			CreatedAt: time.Now(),
		})
	}

	// Публикуем все события через OutboxPublisher с реальными publisher confirms.
	pub := NewOutboxPublisher(outbox, rmq, 50*time.Millisecond, 10, nil)
	pub.FlushOnce(context.Background())

	unpublished, err := outbox.FetchUnpublished(context.Background(), 10)
	if err != nil {
		t.Fatalf("FetchUnpublished: %v", err)
	}
	if len(unpublished) != 0 {
		t.Fatalf("ожидалось 0 неопубликованных событий после подтверждения RabbitMQ, получено %d", len(unpublished))
	}

	store := newIntegrationJobStore(jobIDs...)
	var active atomic.Int32
	var maxActive atomic.Int32
	var started atomic.Int32
	twoStarted := make(chan struct{})

	proc := integrationProcessor(func(_ context.Context, _ string) error {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		if started.Add(1) == 2 {
			close(twoStarted)
		}
		select {
		case <-twoStarted:
		case <-time.After(3 * time.Second):
			return errors.New("expected concurrent execution across workers")
		}
		active.Add(-1)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	deliveries, err := rmq.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}

	pool := worker.NewPool(proc, store, worker.Config{
		Concurrency: 4,
		QueueSize:   8,
		MaxAttempts: 3,
		RetryDelay:  20 * time.Millisecond,
	})

	poolDone := make(chan error, 1)
	go func() {
		poolDone <- pool.Run(ctx, deliveries)
	}()

	for range jobIDs {
		select {
		case <-store.doneCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for all 4 jobs to complete")
		}
	}

	cancel()
	<-poolDone

	if maxActive.Load() < 2 {
		t.Fatalf("ожидалось конкурентное выполнение >= 2 воркеров, получено %d", maxActive.Load())
	}
	for _, id := range jobIDs {
		if st := store.State(id); st != domain.JobStateDone {
			t.Fatalf("ожидался статус done для %s, получено %s", id, st)
		}
	}
}

func TestRabbitMQIntegrationRetryAndDLQ(t *testing.T) {
	rmq, _, dlq := connectIntegrationRabbitMQ(t)

	store := newIntegrationJobStore("temp-fail", "good-job")
	var failAttempts atomic.Int32

	proc := integrationProcessor(func(_ context.Context, jobID string) error {
		if jobID == "temp-fail" {
			failAttempts.Add(1)
			return errors.New("temporary downstream failure")
		}
		return nil
	})

	for _, id := range []string{"temp-fail", "good-job"} {
		body, _ := json.Marshal(domain.ImportMessage{
			EventID:       "evt-" + id,
			JobID:         id,
			SchemaVersion: domain.ImportMessageSchemaVersion,
		})
		if err := rmq.Publish(context.Background(), body, nil); err != nil {
			t.Fatalf("Publish %s: %v", id, err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	deliveries, err := rmq.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}

	pool := worker.NewPool(proc, store, worker.Config{
		Concurrency: 2,
		MaxAttempts: 3,
		RetryDelay:  20 * time.Millisecond,
	})

	poolDone := make(chan error, 1)
	go func() {
		poolDone <- pool.Run(ctx, deliveries)
	}()

	for range 2 {
		select {
		case <-store.doneCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for retry+DLQ and good-job completion")
		}
	}

	dlqMsg := readOneFromQueue(t, rmq, dlq, 3*time.Second)

	cancel()
	<-poolDone

	if failAttempts.Load() != 3 {
		t.Fatalf("ожидалось ровно 3 попытки для временной ошибки, получено %d", failAttempts.Load())
	}
	if store.State("good-job") != domain.JobStateDone {
		t.Fatalf("валидная задача не должна блокироваться: state=%s", store.State("good-job"))
	}
	if store.State("temp-fail") != domain.JobStateFailed {
		t.Fatalf("ожидался статус failed после исчерпания попыток, получено %s", store.State("temp-fail"))
	}

	var parsed domain.ImportMessage
	if err := json.Unmarshal(dlqMsg.Body, &parsed); err != nil || parsed.JobID != "temp-fail" {
		t.Fatalf("в DLQ ожидалось сообщение temp-fail, получено body=%s err=%v", string(dlqMsg.Body), err)
	}
	if dlqMsg.Headers["x-dead-letter-reason"] == nil {
		t.Fatalf("ожидался заголовок x-dead-letter-reason в DLQ-сообщении")
	}
}

func TestRabbitMQIntegrationPermanentErrorToDLQ(t *testing.T) {
	rmq, _, dlq := connectIntegrationRabbitMQ(t)

	store := newIntegrationJobStore("invalid-json")
	var attempts atomic.Int32

	proc := integrationProcessor(func(_ context.Context, _ string) error {
		attempts.Add(1)
		return fmt.Errorf("%w: invalid trace payload", domain.ErrInvalidFormat)
	})

	body, _ := json.Marshal(domain.ImportMessage{
		EventID:       "evt-invalid",
		JobID:         "invalid-json",
		SchemaVersion: domain.ImportMessageSchemaVersion,
	})
	if err := rmq.Publish(context.Background(), body, nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	deliveries, err := rmq.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}

	pool := worker.NewPool(proc, store, worker.Config{
		Concurrency: 1,
		MaxAttempts: 3,
		RetryDelay:  20 * time.Millisecond,
	})

	poolDone := make(chan error, 1)
	go func() {
		poolDone <- pool.Run(ctx, deliveries)
	}()

	select {
	case <-store.doneCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for invalid-json job to fail")
	}

	dlqMsg := readOneFromQueue(t, rmq, dlq, 3*time.Second)

	cancel()
	<-poolDone

	if attempts.Load() != 1 {
		t.Fatalf("ошибка формата не должна повторяться, попыток=%d", attempts.Load())
	}
	if store.State("invalid-json") != domain.JobStateFailed {
		t.Fatalf("ожидался статус failed, получено %s", store.State("invalid-json"))
	}
	if len(dlqMsg.Body) == 0 {
		t.Fatal("ожидалось непустое тело сообщения в DLQ")
	}
}

func TestRabbitMQIntegrationGracefulShutdownRequeues(t *testing.T) {
	rmq, _, _ := connectIntegrationRabbitMQ(t)

	store := newIntegrationJobStore("requeue-me")
	body, _ := json.Marshal(domain.ImportMessage{
		EventID:       "evt-requeue",
		JobID:         "requeue-me",
		SchemaVersion: domain.ImportMessageSchemaVersion,
	})
	if err := rmq.Publish(context.Background(), body, nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Первый запуск воркера прерывается отменой контекста (имитация SIGTERM).
	started := make(chan struct{})
	ctx1, cancel1 := context.WithCancel(context.Background())
	deliveries1, err := rmq.Consume(ctx1)
	if err != nil {
		t.Fatalf("Consume #1: %v", err)
	}

	pool1 := worker.NewPool(integrationProcessor(func(ctx context.Context, _ string) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}), store, worker.Config{Concurrency: 1})

	done1 := make(chan error, 1)
	go func() { done1 <- pool1.Run(ctx1, deliveries1) }()

	<-started
	cancel1()
	<-done1

	// Имитируем истечение lease: возвращаем статус в queued и поднимаем новый воркер.
	store.mu.Lock()
	store.states["requeue-me"] = domain.JobStateQueued
	store.mu.Unlock()

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	deliveries2, err := rmq.Consume(ctx2)
	if err != nil {
		t.Fatalf("Consume #2: %v", err)
	}

	pool2 := worker.NewPool(integrationProcessor(func(_ context.Context, _ string) error {
		return nil
	}), store, worker.Config{Concurrency: 1})

	done2 := make(chan error, 1)
	go func() { done2 <- pool2.Run(ctx2, deliveries2) }()

	select {
	case <-store.doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("возвращённое при остановке сообщение не было обработано повторно")
	}

	cancel2()
	<-done2

	if store.State("requeue-me") != domain.JobStateDone {
		t.Fatalf("ожидался статус done после повторной доставки, получено %s", store.State("requeue-me"))
	}
}
