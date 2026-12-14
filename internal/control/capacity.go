package control

import (
	"context"
	"errors"
	"slices"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type Occupancy struct {
	Partition                                                 string `json:",omitempty"`
	PhysicalFree                                              int64
	Reason                                                    string
	Kind                                                      string
	Protected, Pending, Backlog, Ceiling, Used, Free, Deficit int64
}
type CapacityView struct {
	Snapshot, State string
	At              int64
	Resources       map[string]Occupancy
}

func (s *Service) Capacity(ctx context.Context, a Identity) (CapacityView, error) {
	if !slices.Contains([]string{"operator", "sre", "approver", "auditor", "executor"}, a.Role) {
		return CapacityView{}, model.Fail(403, "forbidden")
	}
	m, b, err := s.Current(ctx, a)
	if err != nil {
		return CapacityView{}, err
	}
	current, err := s.budgets(ctx, b)
	if err != nil {
		return CapacityView{}, err
	}
	now := s.Now().Unix()
	out := CapacityView{Snapshot: m.Snapshot, State: "OBSERVED", At: now, Resources: map[string]Occupancy{}}
	err = store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var latest Manifest
		if err := tx.Read("current/"+a.domain(), &latest); err != nil {
			return err
		}
		if m != latest {
			return model.Fail(412, "stale-snapshot")
		}
		return checkSources(tx, a.domain(), b.Snapshot, now, b.Policy.MaxSkewMS)
	})
	var fault *model.Fault
	if err != nil && !errors.As(err, &fault) && !errors.Is(err, store.Missing) {
		return CapacityView{}, err
	}
	if err != nil || b.Drifted() || !b.Snapshot.Complete || now < b.Snapshot.AsOf || now >= b.Until() {
		out.State = "UNKNOWN"
	}
	failed := map[string]bool{}
	for _, scenario := range b.Snapshot.Scenarios {
		for k := range planner.FailureClosure(b.Snapshot.Graph, scenario.Failed) {
			failed[k] = true
		}
	}
	bound, healthy := map[string]bool{}, map[string]bool{}
	for _, pool := range b.Snapshot.Pools {
		available := pool.Healthy && !failed[pool.ID]
		for _, k := range pool.Resources {
			if failed[k] {
				available = false
			}
		}
		for _, k := range pool.Resources {
			bound[k] = true
			healthy[k] = healthy[k] || available
		}
	}
	for k, v := range b.Snapshot.Resources {
		budget := current[k]
		cap := b.Snapshot.Ceiling(k, failed[k], budget)
		if v.Partition != "" && v.Partition != budget.Partition {
			out.State = "UNKNOWN"
		}
		reason := ""
		switch {
		case failed[k]:
			reason = "resource-failed"
		case bound[k] && !healthy[k]:
			reason = "pool-excluded"
			cap = 0
		case budget.Used >= cap:
			reason = "exhausted"
		}
		out.Resources[k] = Occupancy{Partition: v.Partition, PhysicalFree: max(0, v.Capacity-v.Protected-v.Pending-v.Backlog-budget.Used), Reason: reason, Kind: v.Kind, Protected: v.Protected, Pending: v.Pending, Backlog: v.Backlog, Ceiling: cap, Used: budget.Used, Free: max(0, cap-budget.Used), Deficit: max(0, budget.Used-cap)}
	}
	if out.State == "UNKNOWN" {
		for k, v := range out.Resources {
			v.Reason = "unknown"
			v.Free = 0
			out.Resources[k] = v
		}
	}
	return out, nil
}
