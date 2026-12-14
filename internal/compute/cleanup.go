package compute

import (
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

func (s Snapshot) canShrink(c fleet.Cluster, now int64) bool {
	return (c.State == "ACTIVE" || c.State == "DRAINING" || c.State == "MAINTENANCE") &&
		c.Fresh(now) && (c.Latest().Healthy || c.Latest().Drained) &&
		s.Cluster == c.ID && s.Generation == generation(c) && s.Source == c.Source && s.At > 0 && s.At <= now && now-s.At < Freshness
}

func (s Snapshot) cancel(r *Release, c fleet.Cluster, now int64) error {
	if r.Cancel || r.Stopped() || r.Reserved <= 0 {
		return model.Fail(409, "invalid-state")
	}
	if r.Weight != 0 || r.Observed.Active != 0 || r.Observed.Queue != 0 {
		return model.Fail(409, "drain-unconfirmed")
	}
	if r.Version > 1 && !drained(r, s.At) && !(c.DrainConfirmed(now) && c.Latest().At > r.Changed+platform.RoutingTTL) {
		return model.Fail(409, "drain-unconfirmed")
	}
	r.Generation++
	r.Cancel = true
	r.Spec.Replicas = 0
	r.ScaledAt = now
	r.IdleWindows = 0
	r.HealthySince = 0
	r.Observed = Readback{}
	r.State = "CANCELLING"
	return nil
}

func unallocated(tx *store.Tx, pool string) error {
	allocated, err := fleet.PoolAllocated(tx, pool)
	if err != nil {
		return err
	}
	if allocated {
		return model.Fail(409, "budget-active")
	}
	return nil
}

func (s Snapshot) transitionGroup(r *Release, stop bool, now int64) error {
	if stop {
		if r.Weight == 0 {
			return model.Fail(409, "invalid-state")
		}
	} else {
		if !r.Frozen {
			return model.Fail(409, "invalid-state")
		}
		for _, peer := range s.Releases {
			if sameGroup(r.Spec, peer.Spec) && (peer.Weight > 0 || peer.Frozen && (!drained(&peer, s.At) || !peer.Matched())) {
				return model.Fail(409, "drain-unconfirmed")
			}
		}
		if r.Prior != "" {
			return model.Fail(409, "rollback-unavailable")
		}
		if !r.Healthy() || !s.fits(r.Spec.Key()) {
			return model.Fail(409, "warmup-required")
		}
	}
	for i := range s.Releases {
		peer := &s.Releases[i]
		if !sameGroup(r.Spec, peer.Spec) || !peer.Frozen && peer.Weight == 0 {
			continue
		}
		peer.Frozen = stop
		if !stop || peer.Weight == 100 {
			peer.Prior = ""
		}
		peer.Weight = 0
		if peer != r {
			peer.Version++
			peer.Changed = now
		}
	}
	if !stop {
		r.Weight = 100
	}
	return nil
}
