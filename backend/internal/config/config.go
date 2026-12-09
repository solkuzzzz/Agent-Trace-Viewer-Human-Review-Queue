package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration for the backend service.
type Config struct {
	HTTPAddr          string
	DatabaseURL       string
	RabbitMQURL       string
	RabbitMQQueue     string
	RabbitMQDLQ       string
	RabbitMQPrefetch  int
	WorkerConcurrency int
	WorkerQueueSize   int
	MaxRetryAttempts  int
	RetryDelay        time.Duration
	LeaseTimeout      time.Duration
	OutboxPollPeriod  time.Duration
	OutboxBatchSize   int
}

// Load reads configuration from environment variables with sensible MVP defaults.
func Load() Config {
	return Config{
		HTTPAddr:          getEnv("HTTP_ADDR", ":8080"),
		DatabaseURL:       getEnv("DATABASE_URL", "postgres://traceviewer:traceviewer@localhost:5432/traceviewer?sslmode=disable"),
		RabbitMQURL:       getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
		RabbitMQQueue:     getEnv("RABBITMQ_QUEUE", "trace.import"),
		RabbitMQDLQ:       getEnv("RABBITMQ_DLQ", "trace.import.dlq"),
		RabbitMQPrefetch:  getEnvInt("RABBITMQ_PREFETCH", 8),
		WorkerConcurrency: getEnvInt("WORKER_CONCURRENCY", 4),
		WorkerQueueSize:   getEnvInt("WORKER_QUEUE_SIZE", 16),
		MaxRetryAttempts:  getEnvInt("MAX_RETRY_ATTEMPTS", 3),
		RetryDelay:        getEnvDuration("RETRY_DELAY", 2*time.Second),
		LeaseTimeout:      getEnvDuration("LEASE_TIMEOUT", 2*time.Minute),
		OutboxPollPeriod:  getEnvDuration("OUTBOX_POLL_PERIOD", 500*time.Millisecond),
		OutboxBatchSize:   getEnvInt("OUTBOX_BATCH_SIZE", 50),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}
