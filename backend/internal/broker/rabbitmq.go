package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/worker"
)

const retryCountHeader = "x-retry-count"

// Publisher публикует байты сообщения с заголовками и ждёт подтверждения брокера.
type Publisher interface {
	Publish(ctx context.Context, body []byte, headers map[string]any) error
}

// RabbitMQ оборачивает AMQP-соединение и каналы для работы с устойчивыми очередями.
type RabbitMQ struct {
	conn      *amqp.Connection
	pubCh     *amqp.Channel
	pubMu     sync.Mutex
	confirms  <-chan amqp.Confirmation
	queueName string
	dlqName   string
	prefetch  int
}

// Connect подключается к RabbitMQ, объявляет durable-очереди и включает publisher confirms.
func Connect(url, queueName, dlqName string, prefetch int) (*RabbitMQ, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return ConnectContext(ctx, url, queueName, dlqName, prefetch)
}

// ConnectContext bounds both dialing and the AMQP handshake by the caller's deadline.
func ConnectContext(ctx context.Context, url, queueName, dlqName string, prefetch int) (*RabbitMQ, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if prefetch <= 0 {
		prefetch = 8
	}

	var socket net.Conn
	conn, err := amqp.DialConfig(url, amqp.Config{Dial: func(network, address string) (net.Conn, error) {
		var err error
		socket, err = (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		deadline := time.Now().Add(10 * time.Second)
		if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
			deadline = callerDeadline
		}
		if err = socket.SetDeadline(deadline); err != nil {
			_ = socket.Close()
			return nil, err
		}
		return socket, nil
	}})
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}
	if err := socket.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("clear rabbitmq handshake deadline: %w", err)
	}

	pubCh, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open publisher channel: %w", err)
	}

	if err := pubCh.Confirm(false); err != nil {
		_ = pubCh.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	confirms := pubCh.NotifyPublish(make(chan amqp.Confirmation, 64))

	if _, err := pubCh.QueueDeclare(dlqName, true, false, false, false, nil); err != nil {
		_ = pubCh.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("declare dlq %q: %w", dlqName, err)
	}

	if _, err := pubCh.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		_ = pubCh.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("declare queue %q: %w", queueName, err)
	}

	return &RabbitMQ{
		conn:      conn,
		pubCh:     pubCh,
		confirms:  confirms,
		queueName: queueName,
		dlqName:   dlqName,
		prefetch:  prefetch,
	}, nil
}

// Ready проверяет, что соединение с RabbitMQ открыто.
func (r *RabbitMQ) Ready() bool {
	return r != nil && r.conn != nil && !r.conn.IsClosed() && r.pubCh != nil && !r.pubCh.IsClosed()
}

// Close закрывает канал публикации и AMQP-соединение.
func (r *RabbitMQ) Close() error {
	var errs []error
	if r.pubCh != nil {
		if err := r.pubCh.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if r.conn != nil {
		if err := r.conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Publish отправляет persistent JSON-сообщение в основную очередь и ждёт подтверждения брокера.
func (r *RabbitMQ) Publish(ctx context.Context, body []byte, headers map[string]any) error {
	return r.publishTo(ctx, r.queueName, body, headers)
}

func (r *RabbitMQ) publishTo(ctx context.Context, routingKey string, body []byte, headers map[string]any) error {
	r.pubMu.Lock()
	defer r.pubMu.Unlock()

	expectedTag := r.pubCh.GetNextPublishSeqNo()
	err := r.pubCh.PublishWithContext(ctx, "", routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Headers:      amqp.Table(headers),
		Body:         body,
	})
	if err != nil {
		return fmt.Errorf("publish to %q: %w", routingKey, err)
	}

	return waitForConfirm(ctx, expectedTag, r.confirms)
}

func waitForConfirm(ctx context.Context, expectedTag uint64, confirms <-chan amqp.Confirmation) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case conf, ok := <-confirms:
			if !ok {
				return errors.New("publisher confirm channel closed")
			}
			if conf.DeliveryTag < expectedTag {
				// Пропускаем запоздалое подтверждение от предыдущей публикации, чей ctx уже истёк.
				continue
			}
			if conf.DeliveryTag > expectedTag {
				return fmt.Errorf("unexpected confirm deliveryTag=%d (expected %d)", conf.DeliveryTag, expectedTag)
			}
			if !conf.Ack {
				return fmt.Errorf("broker nacked message (deliveryTag=%d)", conf.DeliveryTag)
			}
			return nil
		}
	}
}

// Consume открывает канал чтения с QoS prefetch и передаёт доставки до отмены ctx.
func (r *RabbitMQ) Consume(ctx context.Context) (<-chan worker.Delivery, error) {
	ch, err := r.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open consumer channel: %w", err)
	}

	if err := ch.Qos(r.prefetch, 0, false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("set qos prefetch=%d: %w", r.prefetch, err)
	}

	rawDeliveries, err := ch.Consume(r.queueName, "", false, false, false, false, nil)
	if err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("start consuming %q: %w", r.queueName, err)
	}

	out := make(chan worker.Delivery)
	session := &consumerSession{channel: ch}
	go func() {
		defer close(out)
		defer session.close()

		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-rawDeliveries:
				if !ok {
					return
				}
				wrapped := &amqpDelivery{
					raw:     d,
					broker:  r,
					session: session,
				}
				select {
				case out <- wrapped:
				case <-ctx.Done():
					_ = wrapped.Nack(true)
					return
				}
			}
		}
	}()

	return out, nil
}

type amqpDelivery struct {
	raw     amqp.Delivery
	broker  *RabbitMQ
	session *consumerSession
}

// Channel.Close starts the AMQP close handshake before the library marks the
// channel closed. An ACK/NACK sent during that handshake can hit a closed or
// reused channel number on the server. Serialize settlements with local close;
// closing the channel itself requeues all remaining unacknowledged deliveries.
type consumerSession struct {
	mu      sync.Mutex
	channel *amqp.Channel
	closed  bool
}

func (s *consumerSession) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	_ = s.channel.Close()
}

func (s *consumerSession) settle(delivery amqp.Delivery, nack, requeue bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return amqp.ErrClosed
	}
	if nack {
		return delivery.Nack(false, requeue)
	}
	return delivery.Ack(false)
}

func (d *amqpDelivery) Body() []byte {
	return d.raw.Body
}

func (d *amqpDelivery) Attempt() int {
	if d.raw.Headers == nil {
		return 1
	}
	v, ok := d.raw.Headers[retryCountHeader]
	if !ok {
		return 1
	}
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	default:
		return 1
	}
}

func (d *amqpDelivery) Ack() error {
	return d.session.settle(d.raw, false, false)
}

func (d *amqpDelivery) Nack(requeue bool) error {
	return d.session.settle(d.raw, true, requeue)
}

func (d *amqpDelivery) Retry(ctx context.Context, nextAttempt int) error {
	headers := map[string]any{
		retryCountHeader: int32(nextAttempt),
	}
	if err := d.broker.publishTo(ctx, d.broker.queueName, d.raw.Body, headers); err != nil {
		return err
	}
	return d.Ack()
}

func (d *amqpDelivery) DeadLetter(ctx context.Context, reason string) error {
	headers := map[string]any{
		"x-dead-letter-reason": reason,
		retryCountHeader:       int32(d.Attempt()),
	}
	if err := d.broker.publishTo(ctx, d.broker.dlqName, d.raw.Body, headers); err != nil {
		return err
	}
	return d.Ack()
}
