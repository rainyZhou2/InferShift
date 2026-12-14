package compute

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
)

func reconcile(ctx context.Context, s *control.Service, d, id string) error {
	if err := scalePass(ctx, s, d, id, false); err != nil {
		return err
	}
	return scalePass(ctx, s, d, id, true)
}

func scalePass(ctx context.Context, s *control.Service, d, id string, grow bool) error {
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		now := s.Now().Unix()
		snap, err := snapshot(tx, d, id, now)
		if err != nil {
			return err
		}
		var changed int
		for _, plan := range snap.scalePlans(now) {
			if changed >= 64 {
				break
			}
			if plan.Desired == plan.Current || grow != (plan.Desired > plan.Current) {
				continue
			}
			r := snap.find(plan.ID)
			desired := plan.Desired
			allocated, err := fleet.PoolAllocated(tx, r.Pool)
			if err != nil {
				return err
			}
			if allocated {
				continue
			}
			if err := snap.scaleToFit(tx, d, r, desired, now); err != nil {
				var fault *model.Fault
				if errors.As(err, &fault) && (fault.Code == "gpu-quota" || fault.Code == "insufficient-devices" || fault.Code == "site-capability-required") {
					continue
				}
				return err
			}
			r.Version++
			r.Changed = now
			changed++
			tx.Put(fmt.Sprintf("compute/autolog/%s%s/%020d", d, r.Spec.ID, r.Version), receipt{model.Hash(r.Intent), "autoscaler", "SCALE", now, Result{r.Spec.ID, r.State, r.Version}})
		}
		if changed > 0 {
			tx.Put("compute/cluster/"+d+id, snap)
		}
		return nil
	})
}

func Run(ctx context.Context, s *control.Service) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	const prefix = "compute/auto/"
	after := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		cycle, cancel := context.WithTimeout(ctx, 4*time.Second)
		keys, err := s.DB.Scan(cycle, prefix, after, 64)
		if err != nil {
			slog.Warn("autoscale scan failed", "error", err)
			cancel()
			continue
		}
		for _, k := range keys {
			if cycle.Err() != nil {
				break
			}
			idx := strings.LastIndexByte(k, '/')
			if err := reconcile(cycle, s, k[len(prefix):idx+1], k[idx+1:]); err != nil {
				var fault *model.Fault
				if !errors.As(err, &fault) || fault.Code != "heartbeat-required" {
					slog.Warn("autoscale held", "cluster", k[idx+1:], "error", err)
				}
			}
			after = k
		}
		if len(keys) == 0 || len(keys) < 64 && after == keys[len(keys)-1] {
			after = ""
		}
		cancel()
	}
}

// Retry only smaller local reservations within the same transaction. A
// larger high-priority step must not lose its last slot to a smaller job.
func (s Snapshot) scaleToFit(tx *store.Tx, d string, r *Release, desired, now int64) error {
	count := r.Spec.Replicas
	for {
		err := s.scaleReserved(tx, d, r, desired, now)
		var fault *model.Fault
		if desired <= count+1 || !errors.As(err, &fault) || (fault.Code != "gpu-quota" && fault.Code != "insufficient-devices") {
			return err
		}
		desired = count + (desired-count)/2
	}
}
