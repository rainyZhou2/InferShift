package gateway

import (
	"context"
	"errors"
	"strings"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

func single(rows []authority.Receipt, err error) (authority.Receipt, error) {
	if len(rows) == 1 {
		return rows[0], err
	}
	return authority.Receipt{}, err
}

func batchRoutes[T authority.Grant | authority.Lease | model.Limit](items []T) (string, []string, error) {
	invalid := model.Fail(400, "invalid-batch")
	if len(items) == 0 || len(items) > authority.MaxBatch {
		return "", nil, invalid
	}
	seen := make(map[string]bool, len(items))
	routes := make([]string, len(items))
	var ingress string
	for i, item := range items {
		var name, route string
		switch v := any(item).(type) {
		case authority.Grant:
			if len(v.Limits) != 1 || v.Limits[0].Ingress != v.Audience {
				return "", nil, model.Fail(403, "invalid-grant")
			}
			name, route = v.Audience, v.Limits[0].Route()
		case authority.Lease:
			name, route = v.Ingress, v.Route
		case model.Limit:
			name, route = v.Ingress, v.Route()
		}
		if !model.ID.MatchString(name) || !strings.HasPrefix(route, name+"/") || i > 0 && name != ingress || seen[route] {
			return "", nil, invalid
		}
		routes[i], ingress, seen[route] = route, name, true
	}
	return ingress, routes, nil
}

func appliedKeys(routes []string) []string {
	keys := make([]string, len(routes))
	for i, route := range routes {
		keys[i] = "applied/" + route
	}
	return keys
}

// InstallBatch commits one ingress at a time. Conflicting equal-order grants
// must leave a durable freeze even when the rest of the batch is rejected.
func (g *Gateway) InstallBatch(ctx context.Context, grants []authority.Grant) ([]authority.Receipt, error) {
	_, routes, err := batchRoutes(grants)
	if err != nil {
		return nil, err
	}
	for _, grant := range grants {
		if err := g.validateGrant(grant); err != nil {
			return nil, err
		}
	}
	keys := appliedKeys(routes)
	rows := make([]authority.Receipt, len(keys))
	frozen := false
	err = store.Update(ctx, g.DB, func(tx *store.Tx) error {
		frozen = false
		if err := tx.Prefetch(keys); err != nil {
			return err
		}
		current := make([]state, len(keys))
		for i, key := range keys {
			s := &current[i]
			if err := tx.Read(key, s); errors.Is(err, store.Missing) {
				continue
			} else if err != nil {
				return err
			}
			if len(s.Grant.Limits) != 1 || s.Grant.Limits[0].Route() != routes[i] {
				return model.Fail(503, "invalid-state")
			}
			if grants[i].Compare(s.Grant.Payload) == 0 {
				if model.Hash(grants[i]) != model.Hash(s.Grant) {
					s.Frozen = true
					tx.Put(key, s)
				}
				frozen = frozen || s.Frozen
				rows[i] = s.receipt()
			}
		}
		if frozen {
			return nil
		}
		for i, key := range keys {
			s := &current[i]
			order := grants[i].Compare(s.Grant.Payload)
			if order < 0 {
				return model.Fail(409, "stale-grant")
			}
			if order == 0 {
				continue
			}
			if err := g.replace(s, grants[i]); err != nil {
				return err
			}
			tx.Put(key, s)
			rows[i] = s.receipt()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if frozen {
		if len(rows) > 1 {
			rows = nil
		}
		return rows, model.Fail(409, "fence-conflict")
	}
	return rows, nil
}

func (g *Gateway) ReadBatch(ctx context.Context, limits []model.Limit) ([]authority.Receipt, error) {
	ingress, routes, err := batchRoutes(limits)
	if err != nil {
		return nil, err
	}
	for _, route := range routes {
		if _, ok := g.Routes[route]; !ok || ingress != g.Audience {
			return nil, model.Fail(404, "unknown-route")
		}
	}
	data, err := g.readRoutes(ctx, routes)
	if err != nil {
		return nil, err
	}
	rows := make([]authority.Receipt, len(routes))
	for i, route := range routes {
		s, ok := data[route]
		if !ok {
			return nil, store.Missing
		}
		if len(s.Grant.Limits) != 1 || s.Grant.Limits[0].Route() != route {
			return nil, model.Fail(503, "invalid-state")
		}
		rows[i] = s.receipt()
		if rows[i].Limit.RPS > 0 && !g.accepts(s, g.Routes[route], g.Now()) {
			rows[i].Frozen = true
		}
	}
	return rows, nil
}

// Etcd.Batch pins all pages to the same revision. A backend with only
// individual reads needs a CAS to reject mixed versions of the local set.
func (g *Gateway) readRoutes(ctx context.Context, routes []string) (map[string]state, error) {
	if _, ok := g.DB.(interface {
		Batch(context.Context, []string) (map[string]store.Entry, error)
	}); ok || len(routes) == 1 {
		return store.Many[state](ctx, g.DB, "applied/", routes)
	}
	var out map[string]state
	err := store.Update(ctx, g.DB, func(tx *store.Tx) error {
		out = make(map[string]state, len(routes))
		for _, route := range routes {
			var s state
			if err := tx.Read("applied/"+route, &s); errors.Is(err, store.Missing) {
				continue
			} else if err != nil {
				return err
			}
			out[route] = s
		}
		return nil
	})
	return out, err
}
