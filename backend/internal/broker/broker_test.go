package broker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

type memOutboxStore struct {
	mu     sync.Mutex
	events []domain.OutboxEvent
}

func (s *memOutboxStore) FetchUnpublished(_ context.Context, limit int) ([]domain.OutboxEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []domain.OutboxEvent
	for _, ev := range s.events {
		if ev.PublishedAt == nil {
			out = append(out, ev)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *memOutboxStore) MarkPublished(_ context.Context, eventID string, publishedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.events {
		if s.events[i].EventID == eventID {
			t := publishedAt
			s.events[i].PublishedAt = &t
			return nil
		}
	}
	return errors.New("event not found")
}

type mockPublisher struct {
	mu        sync.Mutex
	fail      bool
	published [][]byte
}

func (m *mockPublisher) Publish(_ context.Context, body []byte, _ map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.fail {
		return errors.New("broker unavailable")
	}
	cp := make([]byte, len(body))
	copy(cp, body)
	m.published = append(m.published, cp)
	return nil
}

func TestOutboxPublisherMarksPublishedOnlyAfterConfirm(t *testing.T) {
	store := &memOutboxStore{
		events: []domain.OutboxEvent{
			{EventID: "e1", JobID: "j1", CreatedAt: time.Now()},
			{EventID: "e2", JobID: "j2", CreatedAt: time.Now()},
		},
	}
	pub := &mockPublisher{fail: true}

	op := NewOutboxPublisher(store, pub, 20*time.Millisecond, 10, nil)

	// Первая попытка падает: события должны остаться неопубликованными в БД.
	op.FlushOnce(context.Background())

	unpublished, _ := store.FetchUnpublished(context.Background(), 10)
	if len(unpublished) != 2 {
		t.Fatalf("expected 2 unpublished events when broker is down, got %d", len(unpublished))
	}
	if len(pub.published) != 0 {
		t.Fatalf("expected 0 published messages, got %d", len(pub.published))
	}

	// Брокер восстанавливается: оба события публикуются и отмечаются в outbox.
	pub.mu.Lock()
	pub.fail = false
	pub.mu.Unlock()

	op.FlushOnce(context.Background())

	unpublished, _ = store.FetchUnpublished(context.Background(), 10)
	if len(unpublished) != 0 {
		t.Fatalf("expected 0 unpublished events after recovery, got %d", len(unpublished))
	}
	if len(pub.published) != 2 {
		t.Fatalf("expected 2 published messages, got %d", len(pub.published))
	}

	var msg domain.ImportMessage
	if err := json.Unmarshal(pub.published[0], &msg); err != nil {
		t.Fatalf("unmarshal published message: %v", err)
	}
	if msg.EventID != "e1" || msg.JobID != "j1" || msg.SchemaVersion != domain.ImportMessageSchemaVersion {
		t.Fatalf("unexpected message payload: %+v", msg)
	}
}

func TestOutboxPublisherStopsOnCancel(t *testing.T) {
	store := &memOutboxStore{}
	pub := &mockPublisher{}
	op := NewOutboxPublisher(store, pub, 10*time.Millisecond, 10, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- op.Run(ctx)
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected Run error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("OutboxPublisher did not stop on context cancel")
	}
}

func TestWaitForConfirmSkipsStaleConfirmAfterTimeout(t *testing.T) {
	confirms := make(chan amqp.Confirmation, 3)
	// Запоздалый ACK от предыдущей публикации с tag=1, затем NACK для tag=2.
	confirms <- amqp.Confirmation{DeliveryTag: 1, Ack: true}
	confirms <- amqp.Confirmation{DeliveryTag: 2, Ack: false}

	err := waitForConfirm(context.Background(), 2, confirms)
	if err == nil {
		t.Fatal("expected error for NACK on deliveryTag=2, got nil despite stale ACK for tag=1")
	}

	// Теперь ACK именно для tag=3 после ещё одного запоздалого подтверждения tag=2.
	confirms <- amqp.Confirmation{DeliveryTag: 2, Ack: true}
	confirms <- amqp.Confirmation{DeliveryTag: 3, Ack: true}

	if err := waitForConfirm(context.Background(), 3, confirms); err != nil {
		t.Fatalf("expected nil for ACK on deliveryTag=3, got %v", err)
	}
}

func TestWaitForConfirmHandlesTimeoutAndClosedChannel(t *testing.T) {
	confirms := make(chan amqp.Confirmation)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	if err := waitForConfirm(ctx, 1, confirms); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	close(confirms)
	if err := waitForConfirm(context.Background(), 1, confirms); err == nil {
		t.Fatal("expected error when confirms channel is closed")
	}
}
