package control

import (
	"context"
	"slices"

	"infershift/internal/model"
	"infershift/internal/store"
)

type Distribution struct {
	Domain, PlanID, Plan, Group string
	At, Until                   int64
	Limits                      []model.Limit
	Unavailable                 []string `json:",omitempty"`
}

// A route projection is a short-lived routing hint. Only each destination can admit a request.
func (s *Service) Upstream(ctx context.Context, a Identity, ingress string) (Distribution, error) {
	var out Distribution
	denied := model.Fail(403, "upstream-denied")
	if !s.StrictObservations || !s.Guarded || a.Role != "executor" || a.Subject == "" || !model.ID.MatchString(ingress) {
		return out, denied
	}
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var id string
		if e := tx.Read("managed/"+a.domain()+ingress+"/0", &id); e != nil {
			return e
		}
		var p Plan
		if e := tx.Read("plans/"+a.domain()+id, &p); e != nil {
			return e
		}
		if p.ID != id || p.Domain != a.domain() || p.Policy.Upstream != a.Subject || p.Policy.Regional[ingress] == "" {
			return denied
		}
		var err error
		out, err = s.liveDistribution(tx, p)
		return err
	})
	if err != nil {
		return Distribution{}, err
	}
	return out, nil
}

// The console and Edge must agree on the entire group's effective deadline.
func (s *Service) liveDistribution(tx *store.Tx, p Plan) (Distribution, error) {
	var out Distribution
	hold := model.Fail(409, "inactive-group")
	if !s.StrictObservations || !p.Reserved || !p.QuotaTracked || p.Request.Mode != "Guarded" || p.Applied <= 0 || !slices.Contains([]string{"VERIFYING", "COMMITTED"}, p.State) || len(p.Decision.Steps) == 0 {
		return out, hold
	}
	if err := s.fresh(tx, p); err != nil {
		return out, err
	}
	var paths pathSet
	var commit groupCommit
	var seen IngressRead
	if e := p.readPaths(tx, &paths); e != nil {
		return out, e
	}
	if e := tx.Read("activation/"+p.key(), &commit); e != nil {
		return out, e
	}
	if e := tx.Read("ingress-read/"+p.key(), &seen); e != nil {
		return out, e
	}
	now := s.Now().Unix()
	out = Distribution{Domain: p.Domain, PlanID: p.ID, Plan: model.Hash(p.Decision), Group: model.Hash(commit), At: now, Until: min(p.Expires, p.TelemetryUntil(), seen.At+PathTTL), Limits: p.Decision.Steps[0].Limits}
	if len(out.Limits) == 0 || len(out.Limits) != len(seen.Rows) || len(commit.Grants) != len(seen.Rows) || commit.Plan != out.Plan || commit.Resources != model.Hash(p.Charges) || seen.At < p.Applied || seen.At > now {
		return Distribution{}, hold
	}
	for i, l := range out.Limits {
		path, r := paths[l.Ingress], seen.Rows[i]
		if !path.forAppliedPlan() || path.At < p.Applied || r.Frozen || r.Drained || r.Limit != l || r.Group != out.Group || r.Digest != commit.Grants[i] || l.RPS <= 0 {
			return Distribution{}, hold
		}
		if slices.Contains(path.Unavailable, l.Route()) {
			out.Unavailable = append(out.Unavailable, l.Route())
		}
		out.Until = min(out.Until, r.LeaseUntil, path.At+PathTTL)
	}
	permit, err := ReadAtomicPermit(tx, p, now)
	if err != nil {
		return Distribution{}, err
	}
	if permit != nil {
		out.Until = min(out.Until, permit.Until)
	}
	if out.Until <= s.Now().Unix() {
		return Distribution{}, hold
	}
	return out, nil
}
