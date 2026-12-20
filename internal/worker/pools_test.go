package worker

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRPCPoolIsolationAndShutdown(t *testing.T) {
	_, cfg, _ := fixture(t)
	cfg.Concurrency = 1
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	shutdown := func() {
		once.Do(func() {
			if err := s.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	defer shutdown()
	var open atomic.Int64
	entered := make(chan struct{}, 10)
	released := make(chan struct{})
	web := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			entered <- struct{}{}
			select {
			case <-r.Context().Done():
				return
			case <-released:
			}
		}
		w.WriteHeader(204)
	}))
	web.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed:
			open.Add(-1)
		}
	}
	web.Start()
	defer web.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	send := func(client *http.Client, path string) error {
		req, err := http.NewRequestWithContext(ctx, "GET", web.URL+path, nil)
		if err != nil {
			return err
		}
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		_, err = io.Copy(io.Discard, res.Body)
		return err
	}
	results := make(chan error, 10)
	for _, c := range []*http.Client{s.pools.stream, s.pools.trace} {
		tr := c.Transport.(*http.Transport)
		if tr.MaxConnsPerHost != 4 || tr.IdleConnTimeout != 15*time.Second || tr.MaxIdleConnsPerHost != 2 {
			t.Fatal("unbounded or shared transport")
		}
		for range 5 {
			go func() { results <- send(c, "/hold") }()
		}
	}
	for range 8 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("blocked before advertised capacity")
		}
	}
	// A control RPC completes even when both other pools have queued waiters.
	if err := send(s.pools.control, "/renew"); err != nil {
		t.Fatal(err)
	}
	if open.Load() != 9 || len(entered) != 0 {
		t.Fatalf("connections %d, extra requests %d", open.Load(), len(entered))
	}
	close(released)
	for range 10 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	shutdown()
	deadline := time.Now().Add(2 * time.Second)
	for open.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if open.Load() != 0 {
		t.Fatalf("leaked %d connections after shutdown", open.Load())
	}
}
