package compute

import (
	"context"
	"errors"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

func Publish(ctx context.Context, s *control.Service, a control.Identity, q Publication) (Result, error) {
	return write(ctx, s, a, q.Header, "PUBLISH", q, func(tx *store.Tx, d string, _ int64) (Result, error) {
		v := q.Artifact
		if !validArtifact(v) || q.Version != 0 {
			return Result{}, model.Fail(400, "invalid-artifact")
		}
		key := "compute/model/" + d + v.Model + "/" + v.Version
		var prior Artifact
		if err := tx.Read(key, &prior); err == nil {
			return Result{}, model.Fail(409, "version-exists")
		} else if !errors.Is(err, store.Missing) {
			return Result{}, err
		}
		var archived string
		if err := optional(tx, "compute/model-history/"+d+v.Model+"/"+v.Version, &archived); err != nil {
			return Result{}, err
		}
		if archived != "" {
			return Result{}, model.Fail(409, "version-exists")
		}
		var count int
		if err := optional(tx, "compute/models/"+d, &count); err != nil {
			return Result{}, err
		}
		if count >= 1024 {
			return Result{}, model.Fail(429, "repository-full")
		}
		tx.Put(key, v)
		tx.Put("compute/ref/"+d+v.Model+"/"+v.Version, references{Indexed: true})
		tx.Put("compute/models/"+d, count+1)
		return Result{v.Model, "PUBLISHED", 1}, nil
	})
}

func snapshot(tx *store.Tx, d, id string, now int64) (Snapshot, error) {
	var c fleet.Cluster
	var snap Snapshot
	if err := tx.Read("fleet/"+d+id, &c); err != nil {
		return snap, err
	}
	if err := tx.Read("compute/cluster/"+d+id, &snap); err != nil {
		return snap, err
	}
	if snap.DeviceConflict {
		return snap, model.Fail(409, "device-conflict")
	}
	if !snap.fresh(c, now) {
		return snap, model.Fail(409, "heartbeat-required")
	}
	return snap, nil
}

func Deploy(ctx context.Context, s *control.Service, a control.Identity, q Deployment) (Result, error) {
	return write(ctx, s, a, q.Header, "DEPLOY", q, func(tx *store.Tx, d string, now int64) (Result, error) {
		spec := q.Spec
		if q.Version != 0 || !validSpec(spec) || !dnsName(spec.ID) {
			return Result{}, model.Fail(400, "invalid-deployment")
		}
		artifact, err := deploymentArtifact(tx, d, spec)
		if err != nil {
			return Result{}, err
		}
		site, err := loadSite(tx, d, spec.Cluster, now)
		if err != nil {
			return Result{}, err
		}
		if q.ClusterGeneration <= 0 || q.ClusterGeneration != site.Generation {
			return Result{}, model.Fail(412, "stale-target")
		}
		site, err = site.place(spec, artifact, "", 0, now, nil)
		if err != nil {
			return Result{}, err
		}
		r := site.Releases[len(site.Releases)-1]
		if err = saveDeployment(tx, d, q.RequestID, r); err != nil {
			return Result{}, err
		}
		tx.Put("compute/cluster/"+d+spec.Cluster, site.Snapshot)
		return Result{spec.ID, r.State, 1}, nil
	})
}

func drained(r *Release, at int64) bool {
	// Version one has never been exposed to routing.
	return r.Weight == 0 && (r.Version == 1 || at > r.Changed+platform.RoutingTTL) && r.Idle()
}

func (s Snapshot) scale(r *Release, desired, now int64) (int64, error) {
	current := r.Spec.Replicas
	if r.Cancel {
		return 0, model.Fail(409, "invalid-state")
	}
	if desired < 0 || desired > MaxReplicas || r.Spec.Nodes() > 1 && desired > 1 || current == desired {
		return 0, model.Fail(400, "invalid-replicas")
	}
	if !r.Matched() {
		return 0, model.Fail(409, "readback-required")
	}
	if desired < current && !drained(r, s.At) {
		return 0, model.Fail(409, "drain-unconfirmed")
	}
	a := r.Spec.Auto
	if a.Max > 0 && desired != 0 && (desired < a.Min || desired > a.Max) {
		return 0, model.Fail(400, "invalid-replicas")
	}
	retain := desired > current && s.routable(r)
	inc := max(0, desired*r.Spec.Parallel-r.Reserved)
	if _, ok := ResolveRuntime(s.Site, r.Artifact, r.Spec); inc > 0 && !ok {
		return 0, model.Fail(409, "site-capability-required")
	}
	if inc > 0 {
		h := s.hardware(r.Spec.Key())
		if h == nil {
			return 0, model.Fail(409, "insufficient-devices")
		}
		h.Reserved += inc
		r.Reserved += inc
		if !s.holdsAll() {
			h.Reserved -= inc
			r.Reserved -= inc
			return 0, model.Fail(409, "insufficient-devices")
		}
	}
	r.Spec.Replicas = desired
	r.Generation++
	r.ScaledAt = now
	if retain {
		r.State = "EXPANDING"
	} else {
		r.Observed = Readback{}
		r.State = "PENDING"
		r.HealthySince = 0
	}
	r.IdleWindows = 0
	return inc, nil
}

func (s Snapshot) scaleReserved(tx *store.Tx, domain string, r *Release, desired, now int64) error {
	before := *r
	inc, err := s.scale(r, desired, now)
	if err != nil {
		return err
	}
	if err = reserve(tx, domain, inc); err != nil {
		*r = before
		s.hardware(r.Spec.Key()).Reserved -= inc
	}
	return err
}

func (s Snapshot) applyRollout(r *Release, q Mutation, now int64) error {
	action, weight := q.Action, q.Value
	if action == "ABORT" || action == "RESUME" {
		return s.transitionGroup(r, action == "ABORT", now)
	}
	var current *Release
	for i := range s.Releases {
		peer := &s.Releases[i]
		if sameGroup(peer.Spec, r.Spec) && peer.Frozen {
			return model.Fail(409, "group-frozen")
		}
		if peer != r && sameGroup(peer.Spec, r.Spec) && peer.Weight > 0 {
			if current != nil {
				return model.Fail(409, "canary-in-progress")
			}
			current = peer
		}
	}
	if action == "ROLLBACK" {
		previous := s.find(r.Prior)
		if r.Weight == 0 || previous == nil || !sameGroup(r.Spec, previous.Spec) || r.PriorRevision > 0 && r.PriorRevision != previous.Version || !previous.Healthy() || !s.fits(previous.Spec.Key()) || previous.Weight+r.Weight != 100 {
			return model.Fail(409, "rollback-unavailable")
		}
		previous.Weight = 100
		previous.Version++
		previous.Changed = now
		r.Weight = 0
		r.Prior = ""
		return nil
	}
	if action == "DRAIN" {
		if current != nil && current.Weight != 100 {
			return model.Fail(409, "canary-in-progress")
		}
		if r.Weight == 0 {
			return model.Fail(409, "invalid-state")
		}
		r.Weight = 0
		r.Prior = ""
		return nil
	}
	if !r.Healthy() || !s.fits(r.Spec.Key()) {
		return model.Fail(409, "warmup-required")
	}
	switch action {
	case "CANARY", "PREPARE":
		if current == nil || current.Weight != 100 || !current.Healthy() || !s.fits(current.Spec.Key()) || r.Weight != 0 || action == "CANARY" && (weight < 1 || weight > 50) {
			return model.Fail(409, "invalid-canary")
		}
		if current.Spec.ID != q.Peer || current.Version != q.PeerVersion {
			return model.Fail(412, "stale-target")
		}
		if !validCriteria(q.Criteria) {
			return model.Fail(400, "invalid-criteria")
		}
		r.Prior = current.Spec.ID
		r.PriorRevision = current.Version
		r.Criteria = q.Criteria
		if action == "PREPARE" {
			return nil
		}
		current.Prior = ""
		current.PriorRevision = 0
		current.Criteria = nil
		current.Weight = 100 - weight
		r.Weight = weight
		r.PriorRevision++
	case "PROMOTE", "BLUE_GREEN":
		if r.Weight == 100 {
			return model.Fail(409, "invalid-state")
		}
		if current != nil {
			if current.Spec.ID != r.Prior || current.Version != r.PriorRevision || (action == "BLUE_GREEN") != (r.Weight == 0) || s.At < max(r.Changed, r.HealthySince, current.HealthySince)+30 || !current.Healthy() || !s.fits(current.Spec.Key()) {
				return model.Fail(409, "canary-evidence-required")
			}
			if !s.verified(r, current, now) {
				return model.Fail(409, "business-evidence-required")
			}
			current.Weight = 0
			current.Prior = ""
			current.PriorRevision = 0
			current.Criteria = nil
			r.PriorRevision++
		} else if s.Principals[group(r.Spec)].ID != "" {
			return model.Fail(409, "canary-evidence-required")
		} else if action == "BLUE_GREEN" || r.Prior != "" {
			return model.Fail(409, "rollback-unavailable")
		}
		r.Weight = 100
	default:
		return model.Fail(400, "invalid-action")
	}
	if current != nil {
		current.Changed = now
		current.Version++
	}
	return nil
}

func Change(ctx context.Context, s *control.Service, a control.Identity, q Mutation) (Result, error) {
	return write(ctx, s, a, q.Header, q.Action, q, func(tx *store.Tx, d string, now int64) (Result, error) {
		if !model.ID.MatchString(q.ID) || !slices.Contains([]string{"SCALE", "CANARY", "PROMOTE", "DRAIN", "ROLLBACK", "CANCEL", "ABORT", "RESUME", "RESTORE", "PREPARE", "BLUE_GREEN", "ARCHIVE", "COMPLETE_MOVE"}, q.Action) || q.Value != 0 && q.Action != "CANARY" && q.Action != "SCALE" {
			return Result{}, model.Fail(400, "invalid-action")
		}
		if q.Action != "CANARY" && q.Action != "PREPARE" && q.Action != "COMPLETE_MOVE" && (q.Peer != "" || q.PeerVersion != 0 || q.Criteria != nil) {
			return Result{}, model.Fail(400, "invalid-action")
		}
		var cluster string
		if err := tx.Read("compute/id/"+d+q.ID, &cluster); err != nil {
			return Result{}, err
		}
		var snap Snapshot
		var c fleet.Cluster
		if err := tx.Read("fleet/"+d+cluster, &c); err != nil {
			return Result{}, err
		}
		if err := tx.Read("compute/cluster/"+d+cluster, &snap); err != nil {
			return Result{}, err
		}
		if snap.Cluster != cluster || c.State == "RETIRED" && q.Action != "ARCHIVE" {
			return Result{}, model.Fail(409, "cluster-mismatch")
		}
		r := snap.find(q.ID)
		if r == nil || r.Version != q.Version {
			return Result{}, model.Fail(412, "stale-version")
		}
		if _, pending := snap.Pending[q.ID]; pending && q.Action != "DRAIN" && q.Action != "ABORT" {
			return Result{}, model.Fail(409, "deployment-write-pending")
		}
		if q.Action == "ARCHIVE" {
			return snap.archive(tx, d, r, c, ArchiveRecord{Actor: a.Subject, RequestID: q.RequestID, At: now})
		}
		if q.Action != "DRAIN" && q.Action != "ABORT" {
			shrink := q.Action == "CANCEL" || q.Action == "SCALE" && q.Value < r.Spec.Replicas
			if !snap.fresh(c, now) && !(shrink && snap.canShrink(c, now)) {
				return Result{}, model.Fail(409, "heartbeat-required")
			}
			if err := unallocated(tx, r.Pool); err != nil {
				return Result{}, err
			}
		}
		var err error
		principal := snap.Principals[group(r.Spec)]
		switch q.Action {
		case "COMPLETE_MOVE":
			if err = confirmDestination(tx, d, r, q, now); err == nil {
				err = snap.scaleReserved(tx, d, r, 0, now)
			}
		case "SCALE":
			err = snap.scaleReserved(tx, d, r, q.Value, now)
		case "CANCEL":
			err = snap.cancel(r, c, now)
		default:
			err = snap.rollout(r, q, now)
		}
		if err != nil {
			return Result{}, err
		}
		if q.Action == "RESTORE" && snap.find(principal.ID) == nil {
			if err := trackReference(tx, d, r.Artifact, q.RequestID, -1); err != nil {
				return Result{}, err
			}
		}
		if (q.Action == "PROMOTE" || q.Action == "BLUE_GREEN") && r.Prior != "" {
			tx.Put("compute/promotion/"+d+q.RequestID, promotionRecord{q.Action, a.Subject, c.Source, now, snap.Generation, r.Prior, r.PriorRevision - 1, *r.Criteria, snap.Windows[r.Spec.ID]})
		}
		r.Version++
		r.Changed = now
		tx.Put("compute/cluster/"+d+cluster, snap)
		return Result{r.Spec.ID, r.State, r.Version}, nil
	})
}
