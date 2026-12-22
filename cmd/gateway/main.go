// Command gateway runs the standalone Agent Gateway.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lobehub/lobehub-go/internal/bridge"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	cfg := gateway.Config{
		ServiceToken:       os.Getenv("LOOP_GATEWAY_SERVICE_TOKEN"),
		JWTSecret:          os.Getenv("LOOP_GATEWAY_JWT_SECRET"),
		AdminToken:         os.Getenv("LOOP_GATEWAY_ADMIN_TOKEN"),
		CheckpointRedisURL: os.Getenv("LOOP_CHECKPOINT_REDIS_URL"), DeploymentID: os.Getenv("LOOP_DEPLOYMENT_ID"),
		ReceiptToken: os.Getenv("LOOP_DEVICE_RECEIPT_TOKEN"),
		HostURL:      os.Getenv("LOOP_HOST_URL"),
	}
	if origins := os.Getenv("LOOP_GATEWAY_ALLOWED_ORIGINS"); origins != "" {
		cfg.AllowedOrigins = strings.Split(origins, ",")
	}
	for role, target := range map[string]**bridge.Config{"agent": &cfg.AgentBridge, "device": &cfg.DeviceBridge} {
		prefix := "LOOP_" + strings.ToUpper(role) + "_BRIDGE_"
		url, token, version := os.Getenv(prefix+"URL"), os.Getenv(prefix+"TOKEN"), os.Getenv(prefix+"VERSION")
		if url == "" && token == "" && version == "" {
			continue
		}
		if version == "" {
			version = "1"
		}
		n, err := strconv.ParseUint(version, 10, 53)
		if err != nil {
			return errors.New("invalid bridge route version")
		}
		*target = &bridge.Config{Role: role, URL: url, Token: token, Version: n}
	}
	mode := os.Getenv("LOOP_GATEWAY_MODE")
	hybrid := cfg.AgentBridge != nil || cfg.DeviceBridge != nil
	if mode != "" && (mode != "hybrid" && mode != "standalone" || (mode == "hybrid") != hybrid) {
		return errors.New("go-v1 requires standalone Go or a hybrid gateway")
	}
	gw, err := gateway.New(cfg)
	if err != nil {
		return err
	}
	defer gw.Close()
	addr := os.Getenv("LOOP_GATEWAY_ADDR")
	if addr == "" {
		addr = ":8081"
	}
	server := &http.Server{
		Addr: addr, Handler: gw, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second,
		MaxHeaderBytes: 32 << 10,
	}
	errc := make(chan error, 1)
	go func() { errc <- server.ListenAndServe() }()
	log.Printf("Standalone gateway on %s", addr)
	select {
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}
