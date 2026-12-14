package planner

import (
	"context"
	"maps"
	"slices"

	"infershift/internal/model"
)

func rateKey(pool string) string { return "pool-rate/" + pool }
func policyKey(b Bundle) string  { return "policy/" + b.Tenant + "/" + b.Scope }

func verify(ctx context.Context, b Bundle, e model.Evaluation, step model.Step, proof *Evidence, existing map[string]Budget, deadline int64) bool {
	pools := make(map[string]Pool, len(b.Snapshot.Pools))
	for _, pool := range b.Snapshot.Pools {
		pools[pool.ID] = pool
	}
	classes := map[string]Class{}
	for _, a := range b.Policy.Classes {
		classes[a.Name] = a
	}
	domains := slices.Clone(e.Failed)
	for _, x := range b.Snapshot.Scenarios {
		domains = append(domains, x.Failed...)
	}
	lost := FailureClosure(b.Snapshot.Graph, domains)
	assigned := map[string]int64{}
	used := make(map[string]int64, len(proof.Charges))
	shards := map[string]*AtomicShard{}
	seen := make(map[string]bool, len(step.Limits))
	for _, l := range step.Limits {
		if ctx.Err() != nil {
			return false
		}
		route := l.Route()
		p, ok := pools[l.Pool]
		a, known := classes[l.Class]
		if !ok || !known || !p.Healthy || !p.Warm || !p.Canary || lost[p.ID] || p.Ingress != l.Ingress || seen[route] || l.RPS <= 0 || l.Burst != 0 {
			return false
		}
		if !slices.Contains(a.Zones, p.Zone) || !slices.Contains(a.Models, p.Model) || a.Adapter != p.Adapter || a.Session != "new" && a.Session != "replayable" {
			return false
		}
		seen[route] = true
		h := b.Calibration.Profiles[p.Key]
		if a.Input > h.MaxInput || a.Output > h.MaxOutput || h.TTFTms+b.queueBound(p, existing) > b.Policy.TTFTms || a.Output > 1 && h.TPOTms > b.Policy.TPOTms {
			return false
		}
		cold := a.Input
		for _, part := range p.Prefix[a.Name] {
			if b.Snapshot.SourceLost || lost[part.Cache] || part.Until < deadline || !part.Confirmed || part.Key != p.Key {
				break
			}
			cold = max(1, cold-part.Tokens)
		}
		if l.Retry != (l.RPS*a.RetryPermille+999)/1000 {
			return false
		}
		n := l.RPS + l.Retry
		duration := h.TTFTms + h.TPOTms*(a.Output-1)
		if l.InFlight > model.MaxInt || l.InFlight != duration*(n/1000)+(duration*(n%1000)+999)/1000 {
			return false
		}
		assigned[a.Name] += l.RPS
		if e.AtomicShards {
			if shards[l.Ingress] == nil {
				shards[l.Ingress] = &AtomicShard{Ingress: l.Ingress, Charges: map[string]int64{}}
			}
			shard := shards[l.Ingress]
			shard.Routes = append(shard.Routes, route)
		}
		charge := func(key string, amount int64) {
			used[key] += amount
			if e.AtomicShards {
				shards[l.Ingress].Charges[key] += amount
			}
		}
		charge(rateKey(p.ID), n)
		charge(policyKey(b), l.RPS)
		if used[rateKey(p.ID)]+existing[rateKey(p.ID)].Used > h.MaxRPS-h.ErrorRPS {
			return false
		}
		for _, k := range p.Resources {
			if lost[k] {
				return false
			}
			var cost int64
			switch b.Snapshot.Resources[k].Kind {
			case "PREFILL":
				cost = n * cold
			case "DECODE":
				cost = n * a.Output
			case "KV":
				cost = multiply(l.InFlight, h.KVBytes)
			case "LINK":
				cost = multiply(n, h.WireBytes)
			case "JOINT":
				cost = multiply(n, h.JointCost)
			default:
				return false
			}
			if cost > model.MaxInt-used[k] {
				return false
			}
			charge(k, cost)
		}
	}
	if !maps.Equal(used, proof.Charges) || used[policyKey(b)]+existing[policyKey(b)].Used > b.Policy.MaxRPS || used[policyKey(b)]+step.Unassigned != e.Demand {
		return false
	}
	for name, a := range classes {
		if assigned[name]+proof.Unassigned[name] != a.Demand {
			return false
		}
	}
	for k, n := range used {
		if e.AtomicShards && existing[k].Partition != b.Snapshot.Resources[k].Partition {
			return false
		}
		if existing[k].Partition != "" && proof.Capacity[k] > existing[k].Share || n+existing[k].Used+proof.Remaining[k] != proof.Capacity[k] {
			return false
		}
	}
	for _, x := range b.Snapshot.Scenarios {
		if ctx.Err() != nil {
			return false
		}
		for k, v := range b.Snapshot.Resources {
			if used[k] == 0 {
				continue
			}
			cap := v.Capacity
			if pct, ok := x.DeratePermille[k]; ok {
				cap = cap * pct / 1000
			}
			service := cap - v.Protected - v.Pending - existing[k].Used
			if service < used[k]+v.Backlog {
				return false
			}
			if x.RecoverySec > 0 && v.Kind != "KV" && v.Backlog > 0 {
				if (v.Backlog*1000+service-1)/service > b.Policy.TTFTms {
					return false
				}
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(shards)) {
		proof.AtomicShards = append(proof.AtomicShards, *shards[k])
	}
	return true
}
