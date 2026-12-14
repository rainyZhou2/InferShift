package compute

import (
	"cmp"
	"context"
	"slices"

	"infershift/internal/compute/engine"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

func visitClusters(ctx context.Context, s *control.Service, d string, visit func([]Snapshot) error) error {
	const page = 128
	after := ""
	for {
		keys, err := s.DB.Scan(ctx, "compute/cluster/"+d, after, page)
		if err != nil {
			return err
		}
		for batch := range slices.Chunk(keys, 16) {
			states, err := store.Many[Snapshot](ctx, s.DB, "", batch)
			if err != nil {
				return err
			}
			out := make([]Snapshot, 0, len(batch))
			for _, k := range batch {
				state, ok := states[k]
				if !ok {
					return model.Fail(503, "incomplete-inventory")
				}
				out = append(out, state)
			}
			if err := visit(out); err != nil {
				return err
			}
		}
		if len(keys) < page {
			return nil
		}
		after = keys[len(keys)-1]
	}
}

func Summary(ctx context.Context, s *control.Service, d string) (Dashboard, error) {
	out := Dashboard{Engines: engine.Profiles(), Freshness: Freshness, Artifacts: []Artifact{}}
	out.Clusters = []Snapshot{}
	err := visitClusters(ctx, s, d, func(batch []Snapshot) error {
		for i := range batch {
			state := &batch[i]
			state.ScalePlans = state.scalePlans(s.Now().Unix())
			for idx := range state.Hardware {
				h := &state.Hardware[idx]
				bins, ok := state.pack(h.key())
				h.PlacementBlocked = !ok || state.DeviceConflict
				if !h.PlacementBlocked {
					h.FreeBins = bins
				}
			}
		}
		out.Clusters = append(out.Clusters, batch...)
		return nil
	})
	if err != nil {
		return out, err
	}
	keys, err := s.DB.Scan(ctx, "compute/model/"+d, "", 1024)
	if err != nil {
		return out, err
	}
	artifacts, err := store.Many[Artifact](ctx, s.DB, "", keys)
	if err != nil {
		return out, err
	}
	for _, k := range keys {
		if v, ok := artifacts[k]; ok {
			out.Artifacts = append(out.Artifacts, v)
		}
	}
	err = store.Update(ctx, s.DB, func(tx *store.Tx) error {
		limits, err := platform.Limits(tx, d)
		if err != nil {
			return err
		}
		out.QuotaGPUs = limits.GPUs
		return optional(tx, "used-gpus/"+d, &out.UsedGPUs)
	})
	return out, err
}

func Live(ctx context.Context, s *control.Service, domain string) ([]platform.Target, error) {
	out := []platform.Target{}
	err := visitClusters(ctx, s, domain, func(group []Snapshot) error {
		ids := make([]string, 0, len(group))
		for _, c := range group {
			ids = append(ids, c.Cluster)
		}
		fleetByID, err := store.Many[fleet.Cluster](ctx, s.DB, "fleet/"+domain, ids)
		if err != nil {
			return err
		}
		now := s.Now().Unix()
		for _, snap := range group {
			out = appendTargets(out, snap, fleetByID[snap.Cluster], now)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return currentTargets(out, s.Now().Unix()), nil
}

func appendTargets(out []platform.Target, snap Snapshot, c fleet.Cluster, now int64) []platform.Target {
	if !snap.fresh(c, now) {
		return out
	}
	for _, r := range snap.Releases {
		v := r.Spec
		if !snap.routable(&r) {
			continue
		}
		verified := serving(&r)
		n := verified * v.Parallel
		out = append(out, platform.Target{TokenizerDigest: r.Artifact.TokenizerDigest, ID: v.ID, Cluster: c.ID, Pool: c.Pool, Model: v.Model, Engine: r.Artifact.Engine, Zone: c.Region, Stage: v.Stage, Version: v.Version, GPUs: n, MemoryMiB: n * snap.hardware(v.Key()).MemoryMiB, Ready: verified, Weight: r.Weight, Revision: r.Version, Until: snap.until(c)})
	}
	return out
}

func currentTargets(out []platform.Target, now int64) []platform.Target {
	out = slices.DeleteFunc(out, func(t platform.Target) bool { return t.Until <= now })
	slices.SortFunc(out, func(a, b platform.Target) int { return cmp.Compare(a.ID, b.ID) })
	return out
}
