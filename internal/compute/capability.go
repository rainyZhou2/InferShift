package compute

import (
	"infershift/internal/compute/engine"
	"infershift/internal/compute/placement"
)

func ResolveRuntime(site *engine.Site, a Artifact, s Spec) (engine.Runtime, bool) {
	if site == nil {
		return engine.Runtime{}, s.NodesPerReplica == 0 && a.RuntimeVersion == ""
	}
	r, ok := site.Lookup(a.Engine, a.Image, s.Stage)
	if !ok || s.NodesPerReplica > r.MaxNodes || a.RuntimeVersion != "" && a.RuntimeVersion != r.Version || r.WeightsDigest != a.WeightsDigest || r.TokenizerDigest != a.TokenizerDigest {
		return engine.Runtime{}, false
	}
	return r, true
}

func (s Snapshot) pack(sku string) ([]int64, bool) {
	h := s.hardware(sku)
	if h == nil || h.Reserved > h.GPUs {
		return nil, false
	}
	bins := h.Bins
	constrained := false
	groups := make([]placement.Group, 0, len(s.Releases))
	for _, r := range s.Releases {
		if r.Spec.Key() != sku {
			continue
		}
		if r.Spec.Parallel < 1 || r.Reserved < 0 || r.Reserved%r.Spec.Parallel != 0 {
			return nil, false
		}
		actual, ok := located(r.Intent, r.Observed.PodHosts)
		if !ok || actual > r.Reserved/r.Spec.Parallel {
			return nil, false
		}
		if actual > 0 {
			constrained = true
		}
		if r.Spec.Constrained() {
			constrained = true
			continue
		}
		groups = append(groups, placement.Group{GPUs: r.Spec.Parallel, Nodes: r.Spec.Nodes(), Replicas: r.Reserved/r.Spec.Parallel - actual})
	}
	if constrained {
		free, ok := assignedHosts(h, s.Releases)
		if !ok {
			return nil, false
		}
		bins = make([]int64, 0, len(free))
		for _, host := range free {
			bins = append(bins, host.Units)
		}
	}
	return placement.Pack(bins, groups)
}
func (s Snapshot) fits(sku string) bool { _, ok := s.pack(sku); return ok }
