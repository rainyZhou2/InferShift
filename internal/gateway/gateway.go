package gateway

import (
	"context"
	"crypto/ed25519"
	"errors"
	"time"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

type Route struct {
	RequireProof        bool `json:",omitempty"`
	Scope, Config       string
	MaxRPS, MaxInFlight int64
}

type Gateway struct {
	grantVerifier    authority.GrantVerifier
	RequireLease     bool
	Enabled          bool
	DB               store.Backend
	Issuer, Audience string
	Keys             map[string]ed25519.PublicKey
	Trust            int64
	Routes           map[string]Route
	Now              func() time.Time
	Skew             time.Duration
}

type state struct {
	Group                                  string `json:",omitempty"`
	Accepted, Completed, Settled           int64  `json:",omitempty"`
	LeaseUntil                             int64  `json:",omitempty"`
	DrainSource                            string `json:",omitempty"`
	Grant                                  authority.Grant
	Active, NextStart, NextRetry, LastSeen int64
	Frozen, Drained                        bool
}

func (s state) receipt() authority.Receipt {
	return authority.Receipt{Group: s.Group, Accepted: s.Accepted, Completed: s.Completed, Settled: s.Settled, LeaseUntil: s.LeaseUntil, Digest: s.Grant.Digest(), Limit: s.Grant.Limits[0], Frozen: s.Frozen, Drained: s.Drained, Active: s.Active}
}

func (g *Gateway) Install(ctx context.Context, grant authority.Grant) (authority.Receipt, error) {
	return single(g.InstallBatch(ctx, []authority.Grant{grant}))
}

func (g *Gateway) validateGrant(grant authority.Grant) error {
	if !g.grantVerifier.Verify(g.Keys[grant.KeyID], grant) || grant.Trust != g.Trust || grant.Issuer != g.Issuer || grant.Audience != g.Audience {
		return model.Fail(403, "invalid-grant")
	}
	l := grant.Limits[0]
	bound, ok := g.Routes[l.Route()]
	if !ok || grant.Scope != bound.Scope || l.RPS > 0 && (grant.RequireProof && !bound.RequireProof || grant.Config != bound.Config || l.RPS > bound.MaxRPS || l.InFlight > bound.MaxInFlight) {
		return model.Fail(412, "route-drift")
	}
	return nil
}

// Only called for a strictly newer verified grant after checking all fences.
func (g *Gateway) replace(current *state, grant authority.Grant) error {
	l := grant.Limits[0]
	now := g.Now()
	if current.Active > 0 && current.Grant.Plan != grant.Plan {
		return model.Fail(409, "active-plan")
	}
	if l.RPS > 0 {
		if !g.Enabled {
			return model.Fail(403, "guard-disabled")
		}
		if (g.RequireLease || grant.LeaseUntil != 0) && (grant.LeaseUntil <= now.Add(g.Skew).Unix() || grant.LeaseUntil > now.Add(g.Skew).Unix()+authority.LeaseSec) {
			return model.Fail(412, "invalid-lease")
		}
		if !validAt(grant, now, g.Skew) || now.UnixMicro() < current.LastSeen {
			return model.Fail(412, "invalid-time")
		}
		if current.Grant.Seq > 0 && (!current.Drained || current.Active != 0 || current.Grant.Limits[0].RPS > 0 || current.Frozen) {
			return model.Fail(409, "not-drained")
		}
	}
	if current.Grant.Plan != grant.Plan {
		current.Accepted, current.Completed, current.Settled = 0, 0, 0
	}
	current.Group = ""
	current.Grant = grant
	current.LeaseUntil = grant.LeaseUntil
	current.Frozen = false
	current.Drained = false
	current.DrainSource = ""
	current.LastSeen = max(current.LastSeen, now.UnixMicro())
	return nil
}

func validAt(p authority.Grant, now time.Time, skew time.Duration) bool {
	start, _ := time.Parse(time.RFC3339, p.From)
	end, _ := time.Parse(time.RFC3339, p.Until)
	return !now.Add(-skew).Before(start) && now.Add(skew).Before(end)
}

func (g *Gateway) accepts(s state, bound Route, now time.Time) bool {
	grant := s.Grant
	if (g.RequireLease || grant.LeaseUntil != 0) && (grant.LeaseUntil == 0 || s.LeaseUntil <= now.Add(g.Skew).Unix()) {
		return false
	}
	if !g.Enabled || s.Frozen || grant.Trust != g.Trust || grant.Issuer != g.Issuer || grant.Audience != g.Audience {
		return false
	}
	if bound.Scope != grant.Scope || bound.Config != grant.Config || grant.RequireProof && !bound.RequireProof || !g.grantVerifier.Verify(g.Keys[grant.KeyID], grant) {
		return false
	}
	l := grant.Limits[0]
	return l.RPS <= bound.MaxRPS && l.InFlight <= bound.MaxInFlight && validAt(grant, now, g.Skew)
}

// A probe can cover several routes with the same signing key. Only the
// signature check may be shared, and only within this one admission or probe.
type permitCheck struct {
	permit     *authority.Permit
	verifiedBy string
}

func (c *permitCheck) allows(g *Gateway, s state, now time.Time) bool {
	if s.Grant.LeaseUntil != 0 && s.Group == "" || now.UnixMicro() < s.LastSeen {
		return false
	}
	if s.Grant.Atomic == "" {
		return c.permit == nil
	}
	if c.permit == nil || !c.permit.Matches(s.Grant, s.Group, s.LeaseUntil, now.Add(g.Skew).Unix()) {
		return false
	}
	if c.verifiedBy == "" || c.verifiedBy != s.Grant.KeyID {
		if !c.permit.Verify(g.Keys[s.Grant.KeyID]) {
			return false
		}
		c.verifiedBy = s.Grant.KeyID
	}
	return true
}

func (g *Gateway) Read(ctx context.Context, l model.Limit) (authority.Receipt, error) {
	return single(g.ReadBatch(ctx, []model.Limit{l}))
}

type Event struct {
	Pool, Class, Plan, RequestID, Action string
	Permit                               *authority.Permit `json:",omitempty"`
}

func (g *Gateway) Handle(ctx context.Context, e Event) error {
	if !model.ID.MatchString(e.Pool) || !model.ID.MatchString(e.Class) || !model.ID.MatchString(e.RequestID) || !model.Digest.MatchString(e.Plan) {
		return model.Fail(400, "invalid-event")
	}
	route := g.Audience + "/" + e.Pool + "/" + e.Class
	bound, ok := g.Routes[route]
	if !ok {
		return model.Fail(403, "unknown-route")
	}
	key := "applied/" + route
	ticket := "active/" + route + "/" + e.RequestID
	return store.Update(ctx, g.DB, func(tx *store.Tx) error {
		var s state
		if err := tx.Read(key, &s); err != nil {
			return err
		}
		if len(s.Grant.Limits) != 1 || e.Plan != s.Grant.Plan {
			return model.Fail(409, "wrong-plan")
		}
		l := s.Grant.Limits[0]
		end := terminalKey(route, e.Plan, e.RequestID)
		if e.Action == "FINISH" || e.Action == "START" || e.Action == "RETRY" {
			var previous terminal
			if err := tx.Read(end, &previous); err == nil {
				if e.Action == "FINISH" {
					return nil
				}
				return model.Fail(409, "completed-ticket")
			} else if !errors.Is(err, store.Missing) {
				return err
			}
		}
		switch e.Action {
		case "FREEZE":
			s.Frozen = true
		case "DRAIN":
			if bound.RequireProof || s.Grant.RequireProof {
				return model.Fail(409, "proof-required")
			}
			if l.RPS != 0 || s.Active != 0 {
				return model.Fail(409, "still-active")
			}
			s.Drained = true
		case "FINISH":
			var plan string
			if err := tx.Read(ticket, &plan); err != nil {
				return err
			}
			if s.Active == 0 || plan != e.Plan {
				return model.Fail(409, "wrong-ticket")
			}
			tx.Put(end, terminal{At: g.Now().Unix(), GrantID: s.Grant.ID, Outcome: "FINISHED"})
			tx.Delete(ticket)
			s.Active--
			s.Completed++
		case "START", "RETRY":
			now := g.Now()
			check := permitCheck{permit: e.Permit}
			if l.Route() != route || !g.accepts(s, bound, now) || !check.allows(g, s, now) {
				return model.Fail(403, "inactive-grant")
			}
			if s.Active >= min(l.InFlight, bound.MaxInFlight) {
				return model.Fail(429, "concurrency-limit")
			}
			rate, next := min(l.RPS, bound.MaxRPS), &s.NextStart
			if e.Action == "RETRY" {
				rate, next = l.Retry, &s.NextRetry
			}
			if rate == 0 || now.UnixMicro() < *next {
				return model.Fail(429, "rate-limit")
			}
			var previous string
			if err := tx.Read(ticket, &previous); err == nil {
				return model.Fail(409, "duplicate-ticket")
			} else if !errors.Is(err, store.Missing) {
				return err
			}
			tx.Put(ticket, e.Plan)
			s.LastSeen = now.UnixMicro()
			*next = s.LastSeen + (1000000+rate-1)/rate
			s.Active++
			s.Accepted++
		default:
			return model.Fail(400, "invalid-action")
		}
		tx.Put(key, s)
		return nil
	})
}
