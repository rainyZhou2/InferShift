package partitionplan

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
)

func balance(b planner.Budget, part string) bool {
	return b.Partition == part && b.Used >= 0 && b.Ceiling >= b.Used && b.Ceiling <= model.MaxInt && b.Share >= 0 &&
		((part == "" && b.Share == 0) || (part != "" && b.Used <= b.Share && b.Share <= model.MaxInt))
}

func (in Input) ledgerOK() bool {
	b := in.Bundle
	seen := map[string]bool{}
	check := func(k string) bool { v, ok := in.Existing[k]; seen[k] = true; return ok && balance(v, "") }
	if !check(policyKey(b)) {
		return false
	}
	for _, p := range b.Snapshot.Pools {
		if !check("pool-rate/" + p.ID) {
			return false
		}
	}
	parts := 0
	for k, r := range b.Snapshot.Resources {
		if r.Capacity < 0 || r.Capacity > model.MaxInt || r.Protected < 0 || r.Protected > model.MaxInt || r.Backlog < 0 || r.Backlog > model.MaxInt || r.Pending < 0 || r.Pending > model.MaxInt {
			return false
		}
		if r.Partition == "" {
			if !check(k) {
				return false
			}
			continue
		}
		parts++
		rows := in.Shares[k]
		if len(rows) == 0 || len(rows) > 256 {
			return false
		}
		spare := b.Snapshot.Ceiling(k, false, planner.Budget{Partition: r.Partition, Share: model.MaxInt})
		for owner, v := range rows {
			if !model.ID.MatchString(owner) || !balance(v, r.Partition) || v.Share > spare {
				return false
			}
			spare -= v.Share
		}
	}
	return parts == len(in.Shares) && len(seen) == len(in.Existing)
}

func (in Input) partition(ctx context.Context, now time.Time) ([]component, string) {
	b, e := in.Bundle, in.Request
	s := b.Snapshot
	if (e.Mode != "Replay" && e.Mode != "Advisory") || !e.Valid() || !b.Binds(e) {
		return nil, "invalid-frozen-input"
	}
	if !s.Complete || len(s.Pools) == 0 || len(s.Pools) > 6000 || len(s.Graph) > 500000 || len(s.Sources) != len(s.Pools) || !model.Digest.MatchString(s.Baseline) || b.Calibration.Binding == "" || b.Drifted() {
		return nil, "unverified-topology"
	}
	if now.Unix() < s.AsOf || now.Unix() >= b.Until() || s.SkewMS < 0 || s.SkewMS > b.Policy.MaxSkewMS {
		return nil, "stale-snapshot"
	}
	if s.SourceLost && (!s.ColdFallback || s.UpstreamRPS != e.Demand) {
		return nil, "missing-source-bound"
	}
	var demand int64
	for _, a := range b.Policy.Classes {
		if a.RetryPermille < 0 || a.Priority < 0 || a.Priority > model.MaxInt || a.Demand <= 0 || a.Demand > 1e7 {
			return nil, "invalid-class"
		}
		demand += a.Demand
	}
	if demand != e.Demand {
		return nil, "demand-mismatch"
	}
	for _, id := range e.Failed {
		if _, ok := s.Graph[id]; !ok {
			return nil, "unknown-domain"
		}
	}
	for _, x := range s.Scenarios {
		if x.RetryPermille < 0 || x.RecoverySec < 0 {
			return nil, "invalid-scenario"
		}
		for _, v := range x.DeratePermille {
			if v < 0 || v > 1000 {
				return nil, "invalid-derating"
			}
		}
	}
	// Validate the entire dependency graph (including unreachable vertices)
	// once. Pool-local validation below retains the planner's 32-source bound.
	global := b
	global.Snapshot.Pools = s.Pools[:1]
	global.Snapshot.Sources = map[string]planner.Origin{s.Pools[0].ID: s.Sources[s.Pools[0].ID]}
	if reason := global.Validate(); reason != "" {
		return nil, reason
	}
	if !in.ledgerOK() {
		return nil, "unverified-balances"
	}
	parent := make([]int, len(s.Pools))
	for i := range parent {
		parent[i] = i
	}
	root := func(i int) int {
		for i != parent[i] {
			parent[i] = parent[parent[i]]
			i = parent[i]
		}
		return i
	}
	shared := map[string]int{}
	join := func(i int, key string) {
		if j, ok := shared[key]; ok {
			parent[root(i)] = root(j)
		} else {
			shared[key] = i
		}
	}
	seen := map[string]bool{}
	for i, p := range s.Pools {
		if ctx.Err() != nil {
			return nil, "cancelled"
		}
		if seen[p.ID] || !model.ID.MatchString(p.ID) {
			return nil, "duplicate-pool"
		}
		seen[p.ID] = true
		if profile, ok := b.Calibration.Profiles[p.Key]; !ok || profile.ErrorRPS < 0 {
			return nil, "missing-calibration"
		}
		join(i, "ingress/"+p.Ingress)
		for _, k := range p.Resources {
			r, ok := s.Resources[k]
			if !ok {
				return nil, "unknown-resource"
			}
			if r.Partition == "" {
				join(i, "resource/"+k)
			} else if _, ok := in.Shares[k][p.Ingress]; !ok {
				return nil, "unknown-owner"
			}
		}
	}
	indexed := map[int][]planner.Pool{}
	for i, p := range s.Pools {
		key := root(i)
		indexed[key] = append(indexed[key], p)
	}
	groups := make([]component, 0, len(indexed))
	// Cap repeated ancestors across every projection, not just the input
	// graph. A high-fanout root can otherwise multiply memory by shard count.
	remaining := 1_000_000
	for _, key := range slices.Sorted(maps.Keys(indexed)) {
		pools := indexed[key]
		if len(pools) > planner.MaxTopologyPools {
			return nil, "unsplittable-component"
		}
		slices.SortFunc(pools, func(a, b planner.Pool) int { return cmp.Compare(a.ID, b.ID) })
		group, reason := in.project(ctx, pools, &remaining)
		if reason != "" {
			return nil, reason
		}
		groups = append(groups, group)
	}
	slices.SortFunc(groups, func(a, b component) int { return cmp.Compare(a.shard.Pools[0], b.shard.Pools[0]) })
	return groups, ""
}

func (in Input) project(ctx context.Context, pools []planner.Pool, remaining *int) (component, string) {
	b := in.Bundle
	original := b.Snapshot
	s := &b.Snapshot
	s.Pools = pools
	s.Sources = map[string]planner.Origin{}
	s.Graph = map[string][]string{}
	s.Resources = map[string]planner.Resource{}
	s.Scenarios = slices.Clone(original.Scenarios)
	b.Calibration.Profiles = map[string]planner.Profile{}
	policy := policyKey(b)
	g := component{existing: map[string]planner.Budget{policy: in.Existing[policy]}, owners: map[string]string{}, shard: Shard{Pools: []string{}, Limits: []model.Limit{}, Charges: map[string]int64{}, Proofs: map[string]string{}}}
	roots := slices.Clone(in.Request.Failed)
	for _, p := range pools {
		g.shard.Pools = append(g.shard.Pools, p.ID)
		s.Sources[p.ID] = original.Sources[p.ID]
		roots = append(roots, p.ID)
		b.Calibration.Profiles[p.Key] = in.Bundle.Calibration.Profiles[p.Key]
		for _, blocks := range p.Prefix {
			for _, block := range blocks {
				roots = append(roots, block.Cache)
			}
		}
		rate := "pool-rate/" + p.ID
		g.existing[rate] = in.Existing[rate]
		for _, k := range p.Resources {
			roots = append(roots, k)
			r := original.Resources[k]
			s.Resources[k] = r
			if r.Partition == "" {
				g.existing[k] = in.Existing[k]
			} else {
				// A single solver ledger key cannot aggregate two independently held
				// shares when another shared resource ties their owners together.
				if previous := g.owners[k]; previous != "" && previous != p.Ingress {
					return g, "ambiguous-share-owner"
				}
				g.owners[k] = p.Ingress
				g.existing[k] = in.Shares[k][p.Ingress]
			}
		}
	}
	for i, x := range s.Scenarios {
		roots = append(roots, x.Failed...)
		x.DeratePermille = maps.Clone(x.DeratePermille)
		for k := range x.DeratePermille {
			if _, ok := s.Resources[k]; !ok {
				delete(x.DeratePermille, k)
			}
		}
		s.Scenarios[i] = x
	}
	for len(roots) > 0 {
		if ctx.Err() != nil {
			return g, "cancelled"
		}
		k := roots[len(roots)-1]
		roots = roots[:len(roots)-1]
		if _, ok := s.Graph[k]; ok {
			continue
		}
		deps, ok := original.Graph[k]
		if !ok {
			return g, "missing-dependency"
		}
		*remaining -= 1 + len(deps)
		if *remaining < 0 {
			return g, "projection-limit"
		}
		s.Graph[k] = deps
		roots = append(roots, deps...)
	}
	b.Calibration.Binding = s.CalibrationBinding()
	if reason := b.Validate(); reason != "" {
		return g, reason
	}
	g.b = b
	return g, ""
}
