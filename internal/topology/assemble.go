package topology

import (
	"maps"
	"slices"

	"infershift/internal/model"
	"infershift/internal/planner"
)

type Reading struct {
	RequestID, Cluster, Pool, Hardware, Config string
	Generation, Sequence, Watermark, SkewMS    int64
	Edges                                      map[string][]string
	Resources                                  map[string]Measurement
	Down                                       []string
}
type Measurement struct {
	Capacity, Protected, InFlight, External, Backlog int64
}
type Delta struct {
	Key           string
	Before, After planner.Resource
}
type Preview struct {
	Digest, Snapshot, Requester string
	Revision, AsOf              int64
	Deltas                      []Delta
	Excluded, Added, Removed    []string
	Sources                     map[string]planner.Origin
}

func (v Reading) Valid(now int64) bool {
	if !model.ID.MatchString(v.RequestID) || !model.ID.MatchString(v.Cluster) || !model.ID.MatchString(v.Pool) || !model.ID.MatchString(v.Config) || !model.Digest.MatchString(v.Hardware) || v.Generation < 1 || v.Sequence < 1 || v.Watermark > now || now-v.Watermark >= 45 || v.SkewMS < 0 || v.SkewMS > 1000 || len(v.Resources) < 1 || len(v.Resources) > 16 || len(v.Edges) > 8192 || len(v.Down) > 8192 {
		return false
	}
	for id, r := range v.Resources {
		if !model.ID.MatchString(id) || min(r.Capacity, r.Protected, r.Backlog, r.External, r.InFlight) < 0 || max(r.Capacity, r.Protected, r.Backlog, r.External, r.InFlight) > model.MaxInt || r.External+r.InFlight+r.Protected > model.MaxInt {
			return false
		}
	}
	for id, deps := range v.Edges {
		if !model.ID.MatchString(id) || len(deps) > 4096 {
			return false
		}
		for _, dep := range deps {
			if !model.ID.MatchString(dep) {
				return false
			}
		}
	}
	return true
}
func (v Reading) Binding() string {
	return model.Hash([]any{v.Cluster, v.Pool, v.Config, v.Hardware, v.Generation, v.Edges, v.Down})
}
func lower(r planner.Resource, m Measurement) planner.Resource {
	r.Capacity = min(r.Capacity, m.Capacity)
	r.Protected = max(r.Protected, m.Protected)
	r.Pending = max(r.Pending, m.External+m.InFlight)
	r.Backlog = max(r.Backlog, m.Backlog)
	return r
}
func (v Reading) Compatible(s planner.Snapshot, p planner.Pool, now, skew int64) bool {
	o := s.Sources[p.ID]
	if !v.Valid(now) || v.SkewMS > skew || o.Binding != v.Binding() || v.Sequence < o.Sequence || v.Watermark < o.Watermark {
		return false
	}
	for _, id := range p.Resources {
		r := s.Resources[id]
		m, ok := v.Resources[id]
		if !ok || lower(r, m) != r {
			return false
		}
	}
	return true
}

func Assemble(base, previous planner.Snapshot, rows map[string]Reading, now, maxSkew int64) (planner.Snapshot, Preview, error) {
	s := base
	s.Resources = maps.Clone(base.Resources)
	s.Graph = maps.Clone(base.Graph)
	s.Pools = slices.Clone(base.Pools)
	s.Revision = previous.Revision + 1
	s.AsOf = now
	s.SkewMS = 0
	s.Baseline = model.Hash(base)
	s.Sources = map[string]planner.Origin{}
	out := Preview{Snapshot: model.Hash(previous), Revision: s.Revision, Deltas: []Delta{}, Excluded: []string{}, Added: []string{}, Removed: []string{}, Sources: s.Sources}
	invalid := func() (planner.Snapshot, Preview, error) {
		return planner.Snapshot{}, Preview{}, model.Fail(409, "incomplete-topology")
	}
	if !base.Complete || len(rows) != len(s.Pools) {
		return invalid()
	}
	extra := map[string][]string{}
	measured := map[string]Measurement{}
	down := []string{}
	for _, p := range s.Pools {
		v, ok := rows[p.ID]
		if !ok || !v.Valid(now) || v.Pool != p.ID || v.Config != p.Config || v.SkewMS > maxSkew || len(v.Resources) != len(p.Resources) {
			return invalid()
		}
		s.AsOf = min(s.AsOf, v.Watermark)
		s.SkewMS = max(s.SkewMS, v.SkewMS)
		s.Sources[p.ID] = planner.Origin{Cluster: v.Cluster, Generation: v.Generation, Sequence: v.Sequence, Watermark: v.Watermark, Binding: v.Binding(), Digest: model.Hash(v)}
		for _, id := range p.Resources {
			m, ok := v.Resources[id]
			if !ok {
				return invalid()
			}
			if old, ok := measured[id]; ok && old != m {
				return invalid()
			}
			measured[id] = m
			s.Resources[id] = lower(s.Resources[id], m)
		}
		for id, deps := range v.Edges {
			x := slices.Clone(deps)
			slices.Sort(x)
			x = slices.Compact(x)
			if old, ok := extra[id]; ok && !slices.Equal(old, x) {
				return invalid()
			}
			extra[id] = x
		}
		down = append(down, v.Down...)
	}
	for id, deps := range extra {
		all := append(slices.Clone(s.Graph[id]), deps...)
		slices.Sort(all)
		s.Graph[id] = slices.Compact(all)
	}
	for _, id := range down {
		if _, ok := s.Graph[id]; !ok {
			return invalid()
		}
	}
	failed := planner.FailureClosure(s.Graph, down)
	for i, p := range s.Pools {
		for _, id := range p.Resources {
			if failed[id] {
				failed[p.ID] = true
			}
		}
		if failed[p.ID] {
			s.Pools[i].Healthy = false
			out.Excluded = append(out.Excluded, p.ID)
		}
		s.Pools[i].Prefix = maps.Clone(p.Prefix)
		for name, blocks := range p.Prefix {
			for j, b := range blocks {
				if failed[b.Cache] {
					s.Pools[i].Prefix[name] = blocks[:j]
					break
				}
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.Resources)) {
		if a, b := previous.Resources[id], s.Resources[id]; a != b {
			out.Deltas = append(out.Deltas, Delta{id, a, b})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.Graph)) {
		if old, ok := previous.Graph[id]; !ok || !slices.Equal(old, s.Graph[id]) {
			out.Added = append(out.Added, id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(previous.Graph)) {
		if _, ok := s.Graph[id]; !ok {
			out.Removed = append(out.Removed, id)
		}
	}
	out.Digest = model.Hash(s)
	out.AsOf = s.AsOf
	return s, out, nil
}
