package gateway

import (
	"context"
	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

func (g *Gateway) Renew(ctx context.Context, lease authority.Lease) (authority.Receipt, error) {
	return single(g.RenewBatch(ctx, []authority.Lease{lease}))
}

func (g *Gateway) RenewBatch(ctx context.Context, leases []authority.Lease) ([]authority.Receipt, error) {
	ingress, routes, err := batchRoutes(leases)
	if err != nil {
		return nil, err
	}
	if ingress != g.Audience {
		return nil, model.Fail(400, "invalid-ingress")
	}
	for _, lease := range leases {
		if _, ok := g.Routes[lease.Route]; !ok || !model.Digest.MatchString(lease.Group) || !model.Digest.MatchString(lease.Digest) || lease.Group != leases[0].Group {
			return nil, model.Fail(400, "invalid-lease")
		}
	}
	rows := make([]authority.Receipt, len(leases))
	keys := appliedKeys(routes)
	err = store.Update(ctx, g.DB, func(tx *store.Tx) error {
		if err := tx.Prefetch(keys); err != nil {
			return err
		}
		for i, lease := range leases {
			key, bound := keys[i], g.Routes[lease.Route]
			var s state
			if err := tx.Read(key, &s); err != nil {
				return err
			}
			now := g.Now()
			if len(s.Grant.Limits) != 1 || s.Grant.LeaseUntil == 0 || s.Grant.Limits[0].RPS <= 0 || s.Grant.Limits[0].Route() != lease.Route || s.Grant.Digest() != lease.Digest || now.UnixMicro() < s.LastSeen || !g.accepts(s, bound, now) || lease.Until > now.Add(g.Skew).Unix()+authority.LeaseSec || lease.Until <= now.Add(g.Skew).Unix() {
				return model.Fail(409, "lease-lost")
			}
			if s.Group != "" && s.Group != lease.Group {
				return model.Fail(409, "group-conflict")
			}
			if s.Group == "" || lease.Until > s.LeaseUntil {
				s.Group = lease.Group
				s.LeaseUntil = max(s.LeaseUntil, lease.Until)
				s.LastSeen = now.UnixMicro()
				tx.Put(key, s)
			}
			rows[i] = s.receipt()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (r Remote) Renew(ctx context.Context, v authority.Lease) (authority.Receipt, error) {
	return r.request(ctx, v.Ingress, "renew", v)
}
