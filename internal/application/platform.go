package application

import (
	"context"
	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/identity"
	"infershift/internal/incidents"
	"infershift/internal/insights"
	"infershift/internal/routing"
	"infershift/internal/workflow"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

func Modules() []func(*http.ServeMux, *control.Service) {
	return []func(*http.ServeMux, *control.Service){
		compute.Register,
		func(m *http.ServeMux, s *control.Service) { routing.Register(m, s, compute.Live, compute.LivePools) },
		insights.Register, workflow.Register, incidents.Register,
	}
}

func Run(ctx context.Context, s *control.Service) {
	var group sync.WaitGroup
	for _, run := range []func(context.Context, *control.Service){compute.Run, routing.Run, insights.Run, insights.RunDrills, workflow.Run} {
		group.Go(func() { run(ctx, s) })
	}
	group.Wait()
}
func CleanSessions(ctx context.Context, p *identity.Provider) {
	timer := time.NewTicker(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			job, cancel := context.WithTimeout(ctx, 8*time.Second)
			err := p.Cleanup(job)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("session cleanup deferred", "error", err)
			}
		}
	}
}
