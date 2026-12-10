package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/config"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/httpapi"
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

	pipeline := &importPipeline{store: db, cfg: cfg, logger: logger}
	pipelineDone := make(chan struct{})
	go func() {
		defer close(pipelineDone)
		pipeline.Run(ctx)
	}()
	defer func() { stop(); <-pipelineDone }()

	api, err := httpapi.New(httpapi.Options{Store: db, Logger: logger, Ready: func(ctx context.Context) error {
		if !pipeline.ready.Load() {
			return httpapi.ErrUnavailable
		}
		return db.Ready(ctx)
	}})
	if err != nil {
		logger.Error("HTTP API configuration failed", "err", err)
		return
	}

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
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
