package compute

import (
	"cmp"
	"context"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type watermark struct{ ID, Digest string }

func summarize(v Inventory) (Snapshot, error) {
	invalid := model.Fail(400, "invalid-inventory")
	if v.Site != nil && !v.Site.Valid() || !model.ID.MatchString(v.Cluster) || !model.ID.MatchString(v.RequestID) || len(v.Nodes) > 4096 || len(v.Readbacks) > MaxDeployments {
		return Snapshot{}, invalid
	}
	s := Snapshot{Site: v.Site, Cluster: v.Cluster, UID: v.UID, At: v.At, DeviceUntil: v.At + Freshness, Generation: v.Version, Nodes: int64(len(v.Nodes)), Hardware: []Hardware{}, Releases: []Release{}}
	names, nodes, ids := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, n := range v.Nodes {
		if !deviceID.MatchString(n.UID) || !deviceID.MatchString(n.Name) || n.Zone != "" && !label.MatchString(n.Zone) || nodes[n.UID] || names[n.Name] || n.GPUs < 0 || n.GPUs > 256 || len(n.Devices) > 256 {
			return s, invalid
		}
		if len(n.Devices) > 0 {
			if n.DevicesAt <= 0 || n.DevicesAt > v.At || v.At-n.DevicesAt >= Freshness {
				return s, invalid
			}
			s.DeviceUntil = min(s.DeviceUntil, n.DevicesAt+Freshness)
		}
		nodes[n.UID] = true
		names[n.Name] = true
		s.GPUs += n.GPUs
		physical := map[string]bool{}
		children := map[string]bool{}
		for _, d := range n.Devices {
			if !deviceID.MatchString(d.UUID) || ids[d.UUID] || !label.MatchString(d.SKU) || d.MemoryMiB < 1 || d.MemoryMiB > 1<<26 || d.UsedMiB < 0 || d.UsedMiB > d.MemoryMiB || d.Util < 0 || d.Util > 100 || len(d.NVLink) > 64 || d.NUMA != "" && !label.MatchString(d.NUMA) {
				return s, invalid
			}
			ids[d.UUID] = true
			if d.Parent != "" {
				if !label.MatchString(d.MIG) {
					return s, invalid
				}
				children[d.Parent] = true
			} else {
				physical[d.UUID] = true
				s.UsedMiB += d.UsedMiB
				s.MemoryMiB += d.MemoryMiB
			}
		}
		for parent := range children {
			if !physical[parent] {
				return s, invalid
			}
		}
		if err := s.addHardware(n, physical, children); err != nil {
			return s, err
		}
	}
	slices.SortFunc(s.Hardware, func(a, b Hardware) int { return cmp.Compare(a.key(), b.key()) })
	return s, nil
}

func uninterrupted(c fleet.Cluster, old Snapshot) bool {
	for i := len(c.History) - 1; i >= 0; i-- {
		m := c.History[i]
		if !m.Healthy || m.GPUs != old.GPUs || i+1 < len(c.History) && c.History[i+1].At-m.At >= fleet.Freshness {
			return false
		}
		if m.At <= old.At {
			return old.At-m.At < fleet.Freshness
		}
	}
	return false
}

func (s *Snapshot) bind(readbacks []Readback, old Snapshot, c fleet.Cluster, now int64) (int64, error) {
	observed := make(map[string]Readback, len(readbacks))
	for _, b := range readbacks {
		if _, ok := observed[b.ID]; ok || b.Actual < 0 || b.Actual > 2*MaxReplicas || b.Ready < 0 || b.Ready > b.Actual || b.Active < 0 || b.Active > 1e9 || b.Queue < 0 || b.Queue > 1e9 || b.Issue != "" && !model.ID.MatchString(b.Issue) {
			return 0, model.Fail(400, "invalid-readback")
		}
		if b.Cleanup != "" && b.Cleanup != "ABSENT" && b.Cleanup != "STOPPED" {
			return 0, model.Fail(400, "invalid-readback")
		}
		r := old.find(b.ID)
		if r == nil || b.Generation != r.Generation || b.Digest != r.Intent.Digest() {
			return 0, model.Fail(412, "stale-readback")
		}
		if len(b.PodHosts) > 0 {
			count, ok := located(r.Intent, b.PodHosts)
			if !ok || count != b.Actual || b.Actual*r.Spec.Parallel > r.Reserved || b.Issue != "" {
				return 0, model.Fail(400, "invalid-readback")
			}
		} else if s.Site != nil && r.Spec.Constrained() && b.Actual > 0 && b.Issue == "" {
			b.Issue = "placement-unconfirmed"
		}
		observed[b.ID] = b
	}
	if old.Generation == s.Generation {
		s.Windows = old.Windows
	}
	var released int64
	for _, r := range old.Releases {
		if r.State == "EXPANDING" && r.Spec.MinReadySec > 0 {
			r.HealthySince = 0
		}
		r.Observed = observed[r.Spec.ID]
		if s.Site != nil && r.Spec.Replicas > 0 && r.Observed.Issue == "" {
			runtime, ok := ResolveRuntime(s.Site, r.Artifact, r.Spec)
			if !ok || runtime.Version != r.Observed.RuntimeVersion || runtime.WeightsDigest != r.Observed.WeightsDigest || runtime.TokenizerDigest != r.Observed.TokenizerDigest || r.Spec.Nodes() > 1 && r.Spec.Nodes() != r.Observed.VerifiedRanks {
				r.Observed.Issue = "runtime-unconfirmed"
			}
		}
		switch {
		case r.Cancel && !r.Matched():
			r.State = "CANCELLING"
		case !r.Matched():
			r.State = "PENDING"
		case !r.Warmed() && r.Spec.Replicas > 0:
			r.State = "WARMING"
		case r.Spec.Replicas == 0:
			r.State = "STOPPED"
		default:
			r.State = "READY"
		}
		if r.Observed.Issue != "" {
			r.State = "HOLD"
		}
		if r.Matched() && r.Weight == 0 && r.Idle() {
			if drained(&r, s.At) {
				r.IdleWindows = min(3, r.IdleWindows+1)
			} else {
				r.IdleWindows = 0
			}
			if desired := r.Spec.Replicas * r.Spec.Parallel; desired < r.Reserved {
				released += r.Reserved - desired
				r.Reserved = desired
			}
		} else {
			r.IdleWindows = 0
		}
		if h := s.hardware(r.Spec.Key()); h != nil {
			h.Reserved += r.Reserved
		}
		s.Releases = append(s.Releases, r)
	}
	fresh := s.fresh(c, now)
	continuous := old.Generation == s.Generation && s.At < old.DeviceUntil && uninterrupted(c, old)
	for i := range s.Releases {
		r := &s.Releases[i]
		if !r.Warmed() || !fresh || !s.fits(r.Spec.Key()) {
			r.HealthySince = 0
			r.IdleWindows = 0
			if r.State == "READY" {
				r.State = "HOLD"
			}
		} else if r.HealthySince == 0 || !continuous {
			r.HealthySince = s.At
			r.IdleWindows = min(1, r.IdleWindows)
		}
		if r.State == "READY" && s.At-r.HealthySince < r.Spec.MinReadySec {
			r.State = "WARMING"
			r.IdleWindows = 0
		}
	}
	return released, nil
}

func Observe(ctx context.Context, s *control.Service, a control.Identity, v Inventory) (Result, error) {
	out := Result{ID: v.Cluster, State: "OBSERVED", Version: v.Version}
	if a.Role != "observer" {
		return Result{}, model.Fail(403, "forbidden")
	}
	summary, err := summarize(v)
	if err != nil {
		return Result{}, err
	}
	summary.Source = a.Subject
	digest := model.Hash(v)
	domain := platform.Domain(a)
	key := domain + v.Cluster
	err = store.Update(ctx, s.DB, func(tx *store.Tx) error {
		c, p, err := bound(tx, a, v.Cluster)
		if err != nil {
			return err
		}
		if v.UID != p.UID {
			return model.Fail(403, "wrong-observer")
		}
		if v.Version != generation(c) {
			return model.Fail(412, "stale-version")
		}
		var history []watermark
		if err = optional(tx, "compute/water/"+key, &history); err != nil {
			return err
		}
		for _, prior := range history {
			if prior.ID == v.RequestID {
				if prior.Digest != digest {
					return model.Fail(409, "idempotency-conflict")
				}
				return nil
			}
		}
		var prior Snapshot
		if err = optional(tx, "compute/cluster/"+key, &prior); err != nil {
			return err
		}
		if prior.Site != nil && v.Site == nil {
			return model.Fail(409, "site-capability-required")
		}
		now := s.Now().Unix()
		if v.At <= prior.At || v.At > now || now-v.At >= Freshness || v.At < c.Changed {
			return model.Fail(409, "stale-sample")
		}
		state := summary
		state.Principals = prior.Principals
		state.Pending = prior.Pending
		if err = state.claim(tx, key, prior, v); err != nil {
			return err
		}
		state.Hardware = slices.Clone(summary.Hardware)
		released, err := state.bind(v.Readbacks, prior, c, now)
		if err != nil {
			return err
		}
		if err = reserve(tx, domain, -released); err != nil {
			return err
		}
		history = append(history, watermark{v.RequestID, digest})
		tx.Put("compute/water/"+key, history[max(0, len(history)-64):])
		tx.Put("compute/cluster/"+key, state)
		if state.extendsEligibility(prior, c, now) {
			tx.KeepEligibility("compute/cluster/" + key)
		}
		tx.Put("compute/nodes/"+key, v)
		return nil
	})
	return out, err
}

// ValidateTargets reads only freshness and each pinned release's
// version and routability. A heartbeat may preserve the admission fence
// only when every previously usable target is still usable.
func (s Snapshot) extendsEligibility(prior Snapshot, c fleet.Cluster, now int64) bool {
	if !s.fresh(c, now) || !prior.fresh(c, now) || s.DeviceUntil < prior.DeviceUntil || s.At < prior.At || s.UID != prior.UID || s.DeviceHash != prior.DeviceHash || s.OwnerEpoch != prior.OwnerEpoch {
		return false
	}
	for i := range prior.Releases {
		old := &prior.Releases[i]
		if !prior.routable(old) {
			continue
		}
		next := s.find(old.Spec.ID)
		if next == nil || next.Version != old.Version || next.Digest() != old.Digest() || !s.routable(next) {
			return false
		}
	}
	return true
}

func reserve(tx *store.Tx, d string, delta int64) error {
	if delta == 0 {
		return nil
	}
	var current int64
	if err := optional(tx, "used-gpus/"+d, &current); err != nil {
		return err
	}
	if current < 0 || delta < -current || current > model.MaxInt-delta {
		return model.Fail(409, "quota-accounting")
	}
	if delta > 0 {
		q, err := platform.Limits(tx, d)
		if err != nil {
			return err
		}
		if q.GPUs > 0 && current+delta > q.GPUs {
			return model.Fail(409, "gpu-quota")
		}
	}
	tx.Put("used-gpus/"+d, current+delta)
	return nil
}

// ExpansionUntil returns the exclusive expiry of local capacity evidence. Zero forbids growth.
func ExpansionUntil(v Inventory, p Assignment, m fleet.Sample) int64 {
	ids, _, err := topology(v)
	if err != nil || p.DrainPending || (p.DeviceHash != "" && model.Hash(ids) != p.DeviceHash) {
		return 0
	}
	if !m.Healthy || m.At <= 0 || m.At > v.At || p.UID != v.UID || p.Generation != v.Version || p.State != "ACTIVE" || len(p.Intents) != len(p.Reserved) {
		return 0
	}
	s, err := summarize(v)
	if err != nil || s.GPUs != m.GPUs {
		return 0
	}
	for _, n := range v.Nodes {
		var physical int64
		for _, d := range n.Devices {
			if d.Parent == "" {
				physical++
			}
		}
		if physical != n.GPUs {
			return 0
		}
	}
	seen := map[string]bool{}
	for _, i := range p.Intents {
		spec := i.Spec
		n, ok := p.Reserved[spec.ID]
		if !ok || seen[spec.ID] || i.Generation < 1 || spec.Cluster != v.Cluster || i.Pool != p.Pool || spec.Parallel < 1 || spec.Parallel > 64 || spec.Replicas < 0 || spec.Replicas > MaxReplicas || n < spec.Parallel*spec.Replicas || n > spec.Parallel*MaxReplicas || n%spec.Parallel != 0 {
			return 0
		}
		seen[spec.ID] = true
		if n == 0 {
			continue
		}
		h := s.hardware(spec.Key())
		if h == nil {
			return 0
		}
		h.Reserved += n
		s.Releases = append(s.Releases, Release{Intent: i, Reserved: n, Observed: Readback{PodHosts: p.PodHosts[spec.ID]}})
	}
	for _, h := range s.Hardware {
		if h.Reserved > 0 && !s.fits(h.key()) {
			return 0
		}
	}
	return min(s.DeviceUntil, m.At+Freshness)
}
