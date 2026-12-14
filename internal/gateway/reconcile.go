package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type terminal struct {
	At                      int64
	GrantID, Outcome, Proof string
}

func terminalKey(route, plan, id string) string { return "terminal/" + route + "/" + plan + "/" + id }

type Probe struct {
	Plan, Scope string
	Trust       int64
	Serving     bool
	Bindings    []Binding
	Permit      *authority.Permit `json:",omitempty"`
}
type Binding struct {
	Config string
	Limit  model.Limit
}

func (g *Gateway) Check(ctx context.Context, p Probe) error {
	deny := model.Fail(409, "route-unconfirmed")
	if !g.Enabled || p.Trust != g.Trust || !model.Digest.MatchString(p.Plan) || len(p.Bindings) < 1 || len(p.Bindings) > planner.MaxAtomicIngress || !p.Serving && p.Permit != nil || p.Serving && len(p.Bindings) > planner.MaxTargets && p.Permit == nil {
		return deny
	}
	routes := make([]string, len(p.Bindings))
	seen := make(map[string]bool, len(routes))
	for i, v := range p.Bindings {
		l := v.Limit
		route := l.Route()
		b, ok := g.Routes[route]
		if !ok || seen[route] || !b.RequireProof || g.Audience != l.Ingress || b.Scope != p.Scope || v.Config != b.Config || l.RPS <= 0 || l.RPS > b.MaxRPS || l.InFlight < 1 || l.InFlight > b.MaxInFlight {
			return deny
		}
		routes[i], seen[route] = route, true
	}
	states, err := g.readRoutes(ctx, routes)
	if err != nil {
		return err
	}
	check := permitCheck{permit: p.Permit}
	for i, route := range routes {
		if err := ctx.Err(); err != nil {
			return err
		}
		s, ok := states[route]
		if !ok && !p.Serving {
			continue
		}
		if !ok || s.Frozen || len(s.Grant.Limits) != 1 || s.Grant.Limits[0].Route() != route {
			return deny
		}
		if s.Grant.Plan == p.Plan {
			now := g.Now()
			if s.Grant.Limits[0] != p.Bindings[i].Limit || !g.accepts(s, g.Routes[route], now) || p.Serving && !check.allows(g, s, now) {
				return deny
			}
		} else if p.Serving || !s.Drained || s.Active != 0 || s.Grant.Limits[0].RPS != 0 {
			return deny
		}
	}
	return nil
}

type Pending struct {
	Route, Plan, GrantID string
	Since, Active        int64
	Tickets              []string
}
type DrainProof struct {
	Route, Plan, GrantID, SourceDigest        string
	Watermark, Queued, Retrying, InFlight, KV int64
	Terminal                                  []string `json:",omitempty"`
}

func (g *Gateway) Pending(ctx context.Context, route string) (Pending, error) {
	if _, ok := g.Routes[route]; !ok {
		return Pending{}, model.Fail(403, "unknown-route")
	}
	s, err := store.Get[state](ctx, g.DB, "applied/"+route)
	if err != nil {
		return Pending{}, err
	}
	if len(s.Grant.Limits) != 1 || s.Grant.Limits[0].RPS != 0 || s.Drained && s.DrainSource == "" || s.Frozen || s.Grant.Trust != g.Trust {
		return Pending{}, model.Fail(409, "not-draining")
	}
	prefix := "active/" + route + "/"
	keys, err := g.DB.Scan(ctx, prefix, "", 48)
	if err != nil {
		return Pending{}, err
	}
	out := Pending{Route: route, Plan: s.Grant.Plan, GrantID: s.Grant.ID, Since: s.LastSeen / 1e6, Active: s.Active, Tickets: []string{}}
	for _, k := range keys {
		out.Tickets = append(out.Tickets, strings.TrimPrefix(k, prefix))
	}
	return out, nil
}

func (g *Gateway) Reconcile(ctx context.Context, v DrainProof) error {
	if _, ok := g.Routes[v.Route]; !ok || !model.ID.MatchString(v.GrantID) || !model.Digest.MatchString(v.Plan) || !model.Digest.MatchString(v.SourceDigest) || len(v.Terminal) > 48 || !slices.IsSorted(v.Terminal) {
		return model.Fail(400, "invalid-drain")
	}
	if v.Queued != 0 || v.Retrying != 0 || v.InFlight != 0 || v.KV != 0 {
		return model.Fail(409, "still-active")
	}
	return store.Update(ctx, g.DB, func(tx *store.Tx) error {
		key := "applied/" + v.Route
		var s state
		if err := tx.Read(key, &s); err != nil {
			return err
		}
		a := s.Grant
		if a.ID != v.GrantID || a.Plan != v.Plan || s.Frozen || a.Trust != g.Trust || a.Issuer != g.Issuer || a.Audience != g.Audience || !a.Verify(g.Keys[a.KeyID]) || a.Limits[0].Route() != v.Route || a.Limits[0].RPS != 0 {
			return model.Fail(409, "wrong-grant")
		}
		proof := "drain/" + v.Route + "/" + a.ID + "/" + model.Hash(v)
		var old DrainProof
		if err := tx.Read(proof, &old); err == nil {
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		now := g.Now()
		if s.Drained && s.DrainSource == v.SourceDigest {
			return nil
		}
		if s.Drained || v.Watermark > now.Unix() || now.Unix()-v.Watermark > 10 || v.Watermark <= s.LastSeen/1e6+int64((g.Skew+time.Second-1)/time.Second) {
			return model.Fail(409, "stale-drain")
		}
		if len(v.Terminal) == 0 && s.Active != 0 {
			return model.Fail(409, "still-active")
		}
		for _, id := range v.Terminal {
			if !model.ID.MatchString(id) || s.Active <= 0 {
				return model.Fail(409, "wrong-ticket")
			}
			ticket := "active/" + v.Route + "/" + id
			var plan string
			if err := tx.Read(ticket, &plan); err != nil {
				return err
			}
			if plan != v.Plan {
				return model.Fail(409, "wrong-ticket")
			}
			tx.Put(terminalKey(v.Route, v.Plan, id), terminal{At: now.Unix(), GrantID: a.ID, Outcome: "RECONCILED", Proof: model.Hash(v)})
			tx.Delete(ticket)
			s.Active--
			s.Settled++
		}
		s.Drained = s.Active == 0
		if s.Drained {
			s.DrainSource = v.SourceDigest
			tx.Put("drained/"+v.Route+"/"+a.Plan, v)
		}
		tx.Put(proof, v)
		tx.Put(key, s)
		return nil
	})
}
