package control

import (
	"context"
	"slices"
	"sync"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

type batchEndpoint interface {
	InstallBatch(context.Context, []authority.Grant) ([]authority.Receipt, error)
	ReadBatch(context.Context, []model.Limit) ([]authority.Receipt, error)
	RenewBatch(context.Context, []authority.Lease) ([]authority.Receipt, error)
}

// Transport batches never define an authorization boundary. Each response
// must match its original slot, including a separate durable readback.
func dispatchBatches(ctx context.Context, endpoint batchEndpoint, grants []authority.Grant, group string, until int64) []authority.Receipt {
	return runBatches(ctx, endpoint, grants, group, until, writeAndRead)
}

type batchMode int

const (
	writeAndRead batchMode = iota
	signerRead
	prepareLease
)

func runBatches(ctx context.Context, endpoint batchEndpoint, grants []authority.Grant, group string, until int64, mode batchMode) []authority.Receipt {
	out := make([]authority.Receipt, len(grants))
	indices := map[string][]int{}
	for i, g := range grants {
		if len(g.Limits) != 1 || g.Audience != g.Limits[0].Ingress {
			return out
		}
		indices[g.Audience] = append(indices[g.Audience], i)
	}
	var wg sync.WaitGroup
	slots := make(chan struct{}, 16)
	for _, ids := range indices {
		for chunk := range slices.Chunk(ids, authority.MaxBatch) {
			slots <- struct{}{}
			wg.Go(func() {
				defer func() { <-slots }()
				items := make([]authority.Grant, len(chunk))
				limits := make([]model.Limit, len(chunk))
				var leases []authority.Lease
				for i, id := range chunk {
					g := grants[id]
					items[i] = g
					limits[i] = g.Limits[0]
					if group != "" && mode != signerRead {
						if g.LeaseUntil == 0 {
							return
						}
						leases = append(leases, authority.Lease{Ingress: g.Audience, Route: limits[i].Route(), Digest: g.Digest(), Group: group, Until: until})
					}
				}
				valid := func(rows []authority.Receipt, err error) bool {
					if err != nil || len(rows) != len(items) {
						return false
					}
					for i, r := range rows {
						if !r.Matches(items[i]) || group != "" && (r.Group != group || r.LeaseUntil < until) {
							return false
						}
					}
					return true
				}
				if mode != signerRead {
					if group == "" {
						if !valid(endpoint.InstallBatch(ctx, items)) {
							return
						}
					} else {
						rows, err := endpoint.RenewBatch(ctx, leases)
						if !valid(rows, err) {
							return
						}
						// The independent signer performs the durable readback
						// for these preparations before publishing a permit.
						if mode == prepareLease {
							for i, id := range chunk {
								out[id] = rows[i]
							}
							return
						}
					}
				}
				rows, err := endpoint.ReadBatch(ctx, limits)
				if !valid(rows, err) {
					return
				}
				for i, id := range chunk {
					out[id] = rows[i]
				}
			})
		}
	}
	wg.Wait()
	return out
}

func (p Plan) signedKey() string { return "signed-set/" + p.key() + "/" + p.Commands[0].ID }

func (d Dispatcher) loadGrants(ctx context.Context, p Plan) ([]authority.Grant, error) {
	if len(p.Commands) == 0 {
		return nil, store.Missing
	}
	if indexedRegions(p) {
		return store.Get[[]authority.Grant](ctx, d.DB, p.signedKey())
	}
	ids := make([]string, len(p.Commands))
	for i, c := range p.Commands {
		ids[i] = c.ID
	}
	rows, err := store.Many[authority.Grant](ctx, d.DB, "signed/", ids)
	if err != nil {
		return nil, err
	}
	grants := make([]authority.Grant, len(ids))
	for i, id := range ids {
		g, ok := rows[id]
		if !ok {
			return nil, store.Missing
		}
		grants[i] = g
	}
	return grants, nil
}
