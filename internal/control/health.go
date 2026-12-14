package control

import (
	"context"

	"infershift/internal/store"
)

type JobStatus struct {
	Queue   string
	Workers int
}

func requiredQueues(mode string) []string {
	switch mode {
	case "planner":
		return []string{"plan", "flow", "schedule"}
	case "dispatcher":
		return []string{"stop", "deliver", "watch"}
	}
	return nil
}

func recentScan(last, now int64) bool { return last > 0 && last <= now && now-last < 45 }

func (m *QueueMetrics) Progressing(mode string, now int64) bool {
	for _, queue := range requiredQueues(mode) {
		last := m.sample(queue).lastScan.Load()
		if !recentScan(last, now) {
			return false
		}
	}
	return true
}

func (s *Service) jobHealth(ctx context.Context, out *Readiness) error {
	names := requiredQueues("planner")
	if s.Guarded {
		names = append(names, requiredQueues("dispatcher")...)
	}
	keys := make([]string, 0, len(names)*2)
	for _, name := range names {
		keys = append(keys, "workers/"+name, "worker-scan/"+name)
	}
	groups, err := store.Many[map[string]int64](ctx, s.DB, "", keys)
	if err != nil {
		return err
	}
	out.JobsReady = true
	for _, name := range names {
		item := JobStatus{Queue: name}
		for id, expiry := range groups["workers/"+name] {
			if expiry > out.At && recentScan(groups["worker-scan/"+name][id], out.At) {
				item.Workers++
			}
		}
		if item.Workers == 0 {
			out.JobsReady = false
		}
		out.Jobs = append(out.Jobs, item)
	}
	return nil
}
