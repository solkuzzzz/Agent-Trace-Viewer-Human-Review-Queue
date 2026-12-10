package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/broker"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/config"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/repository"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	startupCtx, startupCancel := context.WithTimeout(ctx, 15*time.Second)
	db, err := repository.Open(startupCtx, cfg.DatabaseURL)
	if err != nil {
		startupCancel()
		logger.Error("postgres startup failed", "err", err)
		os.Exit(1)
	}
	if err := db.Migrate(startupCtx); err != nil {
		startupCancel()
		db.Close()
		logger.Error("database migration failed", "err", err)
		os.Exit(1)
	}
	startupCancel()
	defer db.Close()

	var rmq *broker.RabbitMQ
	rmqCtx, rmqCancel := context.WithTimeout(ctx, 15*time.Second)
	rmq, err = connectRabbitMQWithRetry(rmqCtx, cfg)
	rmqCancel()
	if err != nil {
		logger.Warn("rabbitmq not connected at startup", "err", err)
	} else {
		defer func() {
			if err := rmq.Close(); err != nil {
				logger.Error("close rabbitmq", "err", err)
			}
		}()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		probeCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.Ready(probeCtx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "not_ready", "message": "postgres dependency is not ready"})
			return
		}
		if rmq == nil || !rmq.Ready() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"code":    "not_ready",
				"message": "rabbitmq dependency is not ready",
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("http server listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received, draining server")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown failed", "err", err)
	}
}

func connectRabbitMQWithRetry(ctx context.Context, cfg config.Config) (*broker.RabbitMQ, error) {
	var lastErr error
	for {
		conn, err := broker.Connect(cfg.RabbitMQURL, cfg.RabbitMQQueue, cfg.RabbitMQDLQ, cfg.RabbitMQPrefetch)
		if err == nil {
			return conn, nil
		}
		lastErr = err

		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, lastErr
		case <-timer.C:
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
