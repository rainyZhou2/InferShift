package planner

import (
	"maps"
	"slices"

	"infershift/internal/model"
)

const (
	MaxAtomicTargets = 4096
	MaxAtomicIngress = 256
	maxAtomicCharges = MaxPools*(maxPoolResources+1) + 1
)

// An execution shard is one managed ingress with its own persistent fences.
// Shared resources are allocated once by the global planner. The independent
// integer verifier records the exact contribution of each shard to that ledger.
type AtomicShard struct {
	Ingress string
	Routes  []string
	Charges map[string]int64
	Digest  string
}

func shardDigest(d model.Decision, shard AtomicShard, limits []model.Limit) string {
	return model.Hash([]any{"InferShift/Shard/v1", d.PlanID, d.Scope, d.Snapshot, d.Calibration, d.Policy, shard.Ingress, shard.Charges, limits})
}

func (proof *Evidence) bindShards(d *model.Decision) {
	limits := byIngress(d.Steps[0].Limits)
	for i, shard := range proof.AtomicShards {
		proof.AtomicShards[i].Digest = shardDigest(*d, shard, limits[shard.Ingress])
	}
	d.AtomicDigest = model.Hash(proof.AtomicShards)
}
func byIngress(limits []model.Limit) map[string][]model.Limit {
	groups := map[string][]model.Limit{}
	for _, l := range limits {
		groups[l.Ingress] = append(groups[l.Ingress], l)
	}
	return groups
}

// CheckAtomic is repeated before reserving or signing. No client-supplied
// manifest, route ordering or per-shard balance is used as authority.
func (proof Evidence) CheckAtomic(d model.Decision) bool {
	if d.Mode != "Guarded" || d.Verdict != "CANDIDATE" || len(d.Steps) == 0 ||
		len(d.Steps[0].Limits) > MaxAtomicTargets || len(proof.AtomicShards) < 2 || len(proof.AtomicShards) > len(d.Steps[0].Limits) ||
		len(proof.Charges) == 0 || len(proof.Charges) > maxAtomicCharges ||
		d.Proof != model.Hash(proof) || d.AtomicDigest != model.Hash(proof.AtomicShards) {
		return false
	}
	limits := byIngress(d.Steps[0].Limits)
	totals := make(map[string]int64, len(proof.Charges))
	seen := make(map[string]bool, len(d.Steps[0].Limits))
	last := ""
	for _, s := range proof.AtomicShards {
		rows := limits[s.Ingress]
		if s.Ingress <= last || len(rows) == 0 || len(rows) > MaxAtomicIngress || len(rows) != len(s.Routes) ||
			len(s.Charges) == 0 || s.Digest != shardDigest(d, s, rows) || !slices.Equal(proof.Cells[s.Ingress], s.Routes) {
			return false
		}
		for i, l := range rows {
			if s.Routes[i] != l.Route() || seen[s.Routes[i]] {
				return false
			}
			seen[s.Routes[i]] = true
		}
		for k, n := range s.Charges {
			if n <= 0 || n > model.MaxInt-totals[k] {
				return false
			}
			totals[k] += n
		}
		delete(limits, s.Ingress)
		last = s.Ingress
	}
	return len(limits) == 0 && len(proof.Cells) == len(proof.AtomicShards) && maps.Equal(totals, proof.Charges)
}

// Atomic groups share one global charge per resource, one rate budget per
// pool and one policy budget. The store enforces its transaction limits.
func (p Policy) AtomicCells(limits []model.Limit, charges, sources int) (map[string][]string, bool) {
	if len(limits) > MaxAtomicTargets || p.Observer == "" || !p.Guarded || len(p.Regional) < 2 ||
		sources < 0 || sources > MaxPools || charges < 1 || charges > maxAtomicCharges {
		return nil, false
	}
	cells, ok := p.routeCells(limits, MaxAtomicIngress)
	if !ok || len(cells) < 2 {
		return nil, false
	}
	return cells, true
}
