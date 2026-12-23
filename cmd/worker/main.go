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
	"strings"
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
	grace, err := shutdownGrace(os.Getenv("LOOP_SHUTDOWN_GRACE"))
	if err != nil {
		return err
	}
	var previous []string
	if raw := os.Getenv("LOOP_SERVICE_TOKEN_PREVIOUS"); raw != "" {
		previous = strings.Split(raw, ",")
	}
	svc, err := worker.New(worker.Config{
		PreviousServiceTokens: previous,
		MetricsToken:          os.Getenv("LOOP_WORKER_METRICS_TOKEN"),
		TraceS3: worker.TraceS3Config{
			Endpoint:        os.Getenv("LOOP_TRACE_S3_ENDPOINT"),
			Region:          os.Getenv("LOOP_TRACE_S3_REGION"),
			Bucket:          os.Getenv("LOOP_TRACE_S3_BUCKET"),
			AccessKeyID:     os.Getenv("LOOP_TRACE_S3_ACCESS_KEY_ID"),
			SecretAccessKey: os.Getenv("LOOP_TRACE_S3_SECRET_ACCESS_KEY"),
			EnablePathStyle: os.Getenv("LOOP_TRACE_S3_ENABLE_PATH_STYLE"),
		},
		CheckpointRedisURL: os.Getenv("LOOP_CHECKPOINT_REDIS_URL"), DeploymentID: os.Getenv("LOOP_DEPLOYMENT_ID"),
		HostURL: os.Getenv("LOOP_HOST_URL"), AdapterURL: adapter, GatewayURL: os.Getenv("LOOP_GATEWAY_INTERNAL_URL"),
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
	limit, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	return errors.Join(err, srv.Shutdown(limit), svc.Shutdown(limit))
}

// An answer or tool in flight cannot move to another worker. The default covers
// a long answer; the platform must allow at least as much before killing us.
func shutdownGrace(raw string) (time.Duration, error) {
	if raw == "" {
		return 10 * time.Minute, nil
	}
	grace, err := time.ParseDuration(raw)
	if err != nil || grace <= 0 {
		return 0, errors.New("invalid LOOP_SHUTDOWN_GRACE")
	}
	return grace, nil
}
