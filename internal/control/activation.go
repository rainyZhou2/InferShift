package control

import (
	"context"
	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
	"sync"
)

type IngressRead struct {
	At   int64
	Rows []authority.Receipt
}
type groupCommit struct {
	Plan, Resources string
	Grants          []string
	Cells           map[string][]string
}

func bundleCommit(p Plan, grants []authority.Grant) groupCommit {
	c := groupCommit{Cells: p.routes(), Plan: model.Hash(p.Decision), Resources: model.Hash(p.Charges)}
	for _, g := range grants {
		c.Grants = append(c.Grants, g.Digest())
	}
	return c
}
func (d Dispatcher) commitGroup(ctx context.Context, p Plan, grants []authority.Grant) error {
	proof := bundleCommit(p, grants)
	return store.Update(ctx, d.DB, func(tx *store.Tx) error {
		var current Plan
		if err := tx.Read("plans/"+p.key(), &current); err != nil {
			return err
		}
		if current.State != "APPLYING" || current.Version != p.Version || !current.Reserved {
			return store.Conflict
		}
		if err := d.fresh(tx, current); err != nil {
			return err
		}
		tx.Put(p.groupKey(), proof)
		return nil
	})
}

func (d Dispatcher) renew(ctx context.Context, p Plan, grants []authority.Grant, until int64) ([]authority.Receipt, error) {
	unavailable := model.Fail(409, "lease-unconfirmed")
	remote, ok := d.Endpoint.(renewer)
	digest := ""
	if d.StrictObservations {
		if !ok {
			return nil, unavailable
		}
		commit, err := store.Get[groupCommit](ctx, d.DB, p.groupKey())
		if err != nil {
			return nil, err
		}
		digest = model.Hash(commit)
		if digest != model.Hash(bundleCommit(p, grants)) {
			return nil, unavailable
		}
	}
	if endpoint, ok := d.Endpoint.(batchEndpoint); ok && indexedRegions(p) && digest != "" {
		mode := writeAndRead
		if d.Signer != nil && p.Request.AtomicShards {
			mode = prepareLease
		}
		rows := runBatches(ctx, endpoint, grants, digest, until, mode)
		for _, r := range rows {
			if r.Digest == "" {
				return nil, unavailable
			}
		}
		return rows, nil
	}
	receipts := make([]authority.Receipt, len(grants))
	var wg sync.WaitGroup
	slots := make(chan struct{}, 16)
	for i, g := range grants {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			var actual authority.Receipt
			var err error
			if d.StrictObservations {
				if g.LeaseUntil == 0 {
					return
				}
				actual, err = remote.Renew(ctx, authority.Lease{Ingress: g.Audience, Route: g.Limits[0].Route(), Digest: g.Digest(), Group: digest, Until: until})
				if err != nil || !actual.Matches(g) || actual.Group != digest || actual.LeaseUntil < until {
					return
				}
				if p.Request.AtomicShards {
					actual, err = d.Endpoint.Read(ctx, g.Limits[0])
					if err != nil || actual.Group != digest || actual.LeaseUntil < until {
						return
					}
				}
			} else {
				actual, err = d.Endpoint.Read(ctx, g.Limits[0])
			}
			if err == nil && actual.Matches(g) {
				receipts[i] = actual
			}
		})
	}
	wg.Wait()
	for _, r := range receipts {
		if r.Digest == "" {
			return nil, unavailable
		}
	}
	return receipts, nil
}
