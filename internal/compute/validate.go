package compute

import (
	"errors"

	"infershift/internal/model"
	"infershift/internal/store"
)

func serving(r *Release) int64 {
	if r == nil {
		return 0
	}
	previous := *r
	if previous.State == "EXPANDING" && previous.Observed.Ready < previous.Spec.Replicas && previous.Generation > 1 {
		previous.Generation--
		previous.Spec.Replicas = previous.Observed.Ready
		previous.State = "READY"
	}
	if previous.State != "READY" || !previous.Healthy() {
		return 0
	}
	return previous.Spec.Replicas
}

func (s Snapshot) routable(r *Release) bool {
	if r == nil || r.Spec.Cluster != s.Cluster || r.Weight <= 0 || r.Weight > 100 || r.Frozen || serving(r) == 0 {
		return false
	}
	h := s.hardware(r.Spec.Key())
	return h != nil && r.Reserved == r.Spec.Replicas*r.Spec.Parallel && h.Reserved >= r.Reserved && s.fits(r.Spec.Key())
}

// ValidateTargets binds the authorization transaction to the same cluster and release versions used by routing.
func ValidateTargets(tx *store.Tx, domain string, revisions map[string]map[string]int64, now int64) error {
	rejected := model.Fail(409, "target-unavailable")
	if len(revisions) == 0 {
		return rejected
	}
	seen := make(map[string]bool)
	for cluster, targets := range revisions {
		if !model.ID.MatchString(cluster) || len(targets) == 0 || len(targets) > MaxDeployments {
			return rejected
		}
		snap, err := snapshot(tx, domain, cluster, now)
		if errors.Is(err, store.Missing) {
			return rejected
		}
		if err != nil {
			return err
		}
		for id, version := range targets {
			if seen[id] || version < 1 || !model.ID.MatchString(id) {
				return rejected
			}
			seen[id] = true
			r := snap.find(id)
			if !snap.routable(r) || r.Version != version {
				return rejected
			}
		}
	}
	return nil
}
