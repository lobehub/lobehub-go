package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/lobehub/lobehub-go/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	addr := os.Getenv("LOOP_WORKER_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	adapter := os.Getenv("LOOP_ADAPTER_URL")
	if adapter == "" {
		adapter = os.Getenv("LOOP_HOST_URL")
	}
	concurrency := 8
	if raw := os.Getenv("LOOP_CONCURRENCY"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return fmt.Errorf("invalid LOOP_CONCURRENCY")
		}
		concurrency = n
	}
	svc, err := worker.New(worker.Config{
		TraceS3: worker.TraceS3Config{
			Endpoint:        os.Getenv("LOOP_TRACE_S3_ENDPOINT"),
			Region:          os.Getenv("LOOP_TRACE_S3_REGION"),
			Bucket:          os.Getenv("LOOP_TRACE_S3_BUCKET"),
			AccessKeyID:     os.Getenv("LOOP_TRACE_S3_ACCESS_KEY_ID"),
			SecretAccessKey: os.Getenv("LOOP_TRACE_S3_SECRET_ACCESS_KEY"),
			EnablePathStyle: os.Getenv("LOOP_TRACE_S3_ENABLE_PATH_STYLE"),
		},
		CheckpointRedisURL: os.Getenv("LOOP_CHECKPOINT_REDIS_URL"), DeploymentID: os.Getenv("LOOP_DEPLOYMENT_ID"),
		MetricsToken: os.Getenv("LOOP_WORKER_METRICS_TOKEN"),
		HostURL:      os.Getenv("LOOP_HOST_URL"), AdapterURL: adapter, GatewayURL: os.Getenv("LOOP_GATEWAY_INTERNAL_URL"),
		ServiceToken: os.Getenv("LOOP_SERVICE_TOKEN"), GatewayToken: os.Getenv("LOOP_GATEWAY_SERVICE_TOKEN"), Concurrency: concurrency,
	})
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: addr, Handler: svc.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32 << 10}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	slog.Info("starting worker", "addr", addr, "concurrency", concurrency)
	select {
	case <-ctx.Done():
	case err = <-done:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	svc.Drain()
	grace, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return errors.Join(err, srv.Shutdown(grace), svc.Shutdown(grace))
}
