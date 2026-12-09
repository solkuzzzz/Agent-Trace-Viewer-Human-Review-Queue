package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/worker"
)

const retryCountHeader = "x-retry-count"

// Publisher publishes raw message bytes with optional headers and waits for broker confirmation.
type Publisher interface {
	Publish(ctx context.Context, body []byte, headers map[string]any) error
}

// RabbitMQ wraps an AMQP connection and channels for durable queue publishing and consuming.
type RabbitMQ struct {
	conn      *amqp.Connection
	pubCh     *amqp.Channel
	pubMu     sync.Mutex
	confirms  <-chan amqp.Confirmation
	queueName string
	dlqName   string
	prefetch  int
}

// Connect establishes a RabbitMQ connection, declares durable queues, and enables publisher confirms.
func Connect(url, queueName, dlqName string, prefetch int) (*RabbitMQ, error) {
	if prefetch <= 0 {
		prefetch = 8
	}

	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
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

// Ready reports whether the RabbitMQ connection is open.
func (r *RabbitMQ) Ready() bool {
	return r != nil && r.conn != nil && !r.conn.IsClosed()
}

// Close closes the publisher channel and AMQP connection.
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

// Publish sends a persistent JSON message to the main queue and waits for broker confirmation.
func (r *RabbitMQ) Publish(ctx context.Context, body []byte, headers map[string]any) error {
	return r.publishTo(ctx, r.queueName, body, headers)
}

func (r *RabbitMQ) publishTo(ctx context.Context, routingKey string, body []byte, headers map[string]any) error {
	r.pubMu.Lock()
	defer r.pubMu.Unlock()

	err := r.pubCh.PublishWithContext(ctx, "", routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Headers:      amqp.Table(headers),
		Body:         body,
	})
	if err != nil {
		return fmt.Errorf("publish to %q: %w", routingKey, err)
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case conf, ok := <-r.confirms:
		if !ok {
			return errors.New("publisher confirm channel closed")
		}
		if !conf.Ack {
			return fmt.Errorf("broker nacked message (deliveryTag=%d)", conf.DeliveryTag)
		}
		return nil
	}
}

// Consume opens a consumer channel with QoS prefetch and streams wrapped deliveries until ctx is cancelled.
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
	go func() {
		defer close(out)
		defer func() { _ = ch.Close() }()

		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-rawDeliveries:
				if !ok {
					return
				}
				wrapped := &amqpDelivery{
					raw:    d,
					broker: r,
				}
				select {
				case out <- wrapped:
				case <-ctx.Done():
					_ = d.Nack(false, true)
					return
				}
			}
		}
	}()

	return out, nil
}

type amqpDelivery struct {
	raw    amqp.Delivery
	broker *RabbitMQ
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
	return d.raw.Ack(false)
}

func (d *amqpDelivery) Nack(requeue bool) error {
	return d.raw.Nack(false, requeue)
}

func (d *amqpDelivery) Retry(ctx context.Context, nextAttempt int) error {
	headers := map[string]any{
		retryCountHeader: int32(nextAttempt),
	}
	if err := d.broker.publishTo(ctx, d.broker.queueName, d.raw.Body, headers); err != nil {
		return err
	}
	return d.raw.Ack(false)
}

func (d *amqpDelivery) DeadLetter(ctx context.Context, reason string) error {
	headers := map[string]any{
		"x-dead-letter-reason": reason,
		retryCountHeader:       int32(d.Attempt()),
	}
	if err := d.broker.publishTo(ctx, d.broker.dlqName, d.raw.Body, headers); err != nil {
		return err
	}
	return d.raw.Ack(false)
}
