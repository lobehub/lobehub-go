package worker

import (
	"connectrpc.com/connect"
	"context"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/lobehub/lobehub-go/internal/execution"
	"log"
	"net/http"
	"time"
)

func (s *Service) execution() *execution.Store {
	return &execution.Store{DB: s.store.db, Deployment: s.cfg.DeploymentID}
}

func (s *Service) registerRuntime(register func(string, http.Handler)) {
	register(rpc.NewExecutionServiceHandler(s.execution(), connect.WithReadMaxBytes(17<<20)))
}

func (s *Service) Schedule(ctx context.Context, r *connect.Request[v1.ScheduleRequest]) (*connect.Response[v1.Scheduled], error) {
	return s.execution().Schedule(ctx, r)
}

func (s *Service) Cancel(ctx context.Context, r *connect.Request[v1.CancelRequest]) (*connect.Response[v1.Scheduled], error) {
	return s.execution().Cancel(ctx, r)
}

func (s *Service) Due(ctx context.Context, r *connect.Request[v1.DueRequest]) (*connect.Response[v1.DueResponse], error) {
	return s.execution().Due(ctx, r)
}

func (s *Service) collectExecutions(ctx context.Context) {
	store := s.execution()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for p := 0; ; p = (p + 1) % durable.Partitions {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := store.Collect(ctx, p); err != nil && ctx.Err() == nil {
				log.Printf("execution cleanup deferred for partition %d", p)
			}
		}
	}
}
