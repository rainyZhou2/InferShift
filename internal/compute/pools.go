package compute

import (
	"context"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

// LivePools resolves only the requested pool bindings. The caller must revalidate revisions before authorizing writes.
func LivePools(ctx context.Context, s *control.Service, domain string, pools []string) ([]platform.Target, error) {
	unique := slices.Clone(pools)
	slices.Sort(unique)
	out := []platform.Target{}
	for batch := range slices.Chunk(slices.Compact(unique), 16) {
		for _, pool := range batch {
			if !model.ID.MatchString(pool) {
				return nil, model.Fail(400, "invalid-pool")
			}
		}
		bindings, err := store.Many[fleet.Binding](ctx, s.DB, "binding/"+domain, batch)
		if err != nil {
			return nil, err
		}
		ids := make([]string, 0, len(batch))
		now := s.Now().Unix()
		for _, pool := range batch {
			b := bindings[pool]
			if b.Allowed(now) && model.ID.MatchString(b.ID) && !slices.Contains(ids, b.ID) {
				ids = append(ids, b.ID)
			}
		}
		if len(ids) == 0 {
			continue
		}
		clusters, err := store.Many[fleet.Cluster](ctx, s.DB, "fleet/"+domain, ids)
		if err != nil {
			return nil, err
		}
		states, err := store.Many[Snapshot](ctx, s.DB, "compute/cluster/"+domain, ids)
		if err != nil {
			return nil, err
		}
		now = s.Now().Unix()
		for _, pool := range batch {
			b := bindings[pool]
			c := clusters[b.ID]
			if c.ID == b.ID && c.Pool == pool && b.Allowed(now) && c.Latest().At == b.Seen {
				out = appendTargets(out, states[c.ID], c, now)
			}
		}
	}
	return currentTargets(out, s.Now().Unix()), nil
}
