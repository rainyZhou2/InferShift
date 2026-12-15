package control

import (
	"context"
	"errors"
	"maps"
	"slices"

	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
)

const PathTTL int64 = 8

type PathReport struct {
	Ingress, Plan string
	Policy, At    int64
	Serving       bool
	Routes        []string
	Targets       map[string]map[string]int64
	Unavailable   []string `json:",omitempty"`
}
type pathSet map[string]PathReport

func (v PathReport) forAppliedPlan() bool {
	return v.Serving || len(v.Unavailable) > 0
}

// A partial report can only narrow a continuously attested serving set.
// Targets still identify the entire deployment, including quarantined pools.
func (v PathReport) follows(prev PathReport, applied, now int64) bool {
	if prev.At > v.At || prev.At == v.At && len(prev.Unavailable) > 0 && !slices.Equal(v.Unavailable, prev.Unavailable) {
		return false
	}
	if len(v.Unavailable) == 0 {
		return true
	}
	return prev.forAppliedPlan() && prev.At >= applied && now-prev.At < PathTTL && prev.Ingress == v.Ingress &&
		prev.Plan == v.Plan && prev.Policy == v.Policy && slices.Equal(prev.Routes, v.Routes) &&
		maps.EqualFunc(prev.Targets, v.Targets, maps.Equal[map[string]int64, map[string]int64])
}

func (v PathReport) validOutage(strict bool, applied int64) bool {
	if len(v.Unavailable) == 0 {
		return true
	}
	if !strict || applied <= 0 || v.At < applied || v.Serving {
		return false
	}
	remaining := v.Unavailable
	for _, route := range v.Routes {
		if route == remaining[0] {
			remaining = remaining[1:]
			if len(remaining) == 0 {
				return true
			}
		}
	}
	return false
}

func (p Plan) routes() map[string][]string {
	out := map[string][]string{}
	for _, l := range p.Decision.Steps[0].Limits {
		out[l.Ingress] = append(out[l.Ingress], l.Route())
	}
	return out
}

func (s *Service) ReportPaths(ctx context.Context, a Identity, id string, v PathReport) error {
	if a.Role != "executor" || !s.Guarded {
		return model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(id) || !model.ID.MatchString(v.Ingress) || len(v.Targets) == 0 || len(v.Targets) > len(v.Routes) {
		return model.Fail(400, "invalid-paths")
	}
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		domain := a.domain()
		now := s.Now().Unix()
		projection, indexed, err := ReadRegionProjection(tx, domain, id, v.Ingress, a.Subject, now)
		if err != nil {
			return err
		}
		var expected []string
		var limits []model.Limit
		if indexed {
			for _, row := range projection.Bindings {
				limits = append(limits, row.Limit)
				expected = append(expected, row.Limit.Route())
			}
		} else {
			var p Plan
			if err := tx.Read("plans/"+domain+id, &p); err != nil {
				return err
			}
			if indexedRegions(p) || p.Policy.Regional[v.Ingress] != a.Subject || a.Subject == "" || !slices.Contains([]string{"PROPOSED", "APPROVED", "RESERVED", "APPLYING", "VERIFYING", "COMMITTED"}, p.State) {
				return model.Fail(403, "forbidden")
			}
			projection.Expires, projection.Plan, projection.Applied = p.Expires, model.Hash(p.Decision), p.Applied
			if len(v.Unavailable) > 0 {
				if !p.Reserved || !p.QuotaTracked || p.TelemetryUntil() <= now || !slices.Contains([]string{"VERIFYING", "COMMITTED"}, p.State) {
					return model.Fail(412, "stale-paths")
				}
				if _, err := ReadAtomicPermit(tx, p, now); err != nil {
					return err
				}
			}
			limits = p.Decision.Steps[0].Limits
			expected = p.routes()[v.Ingress]
		}
		if v.At > now || now-v.At >= PathTTL || projection.Expires <= now || v.Plan != projection.Plan ||
			v.forAppliedPlan() != (projection.Applied > 0) || !v.validOutage(s.StrictObservations, projection.Applied) ||
			len(v.Routes) == 0 || !slices.Equal(v.Routes, expected) {
			return model.Fail(412, "stale-paths")
		}
		var policy struct{ Version int64 }
		if err := tx.Read("routing/policy/"+domain, &policy); err != nil {
			return err
		}
		if v.Policy != policy.Version || s.ValidateTargets == nil {
			return model.Fail(412, "route-drift")
		}
		for k, m := range v.Targets {
			if !model.ID.MatchString(k) || len(m) == 0 || len(m) > 128 {
				return model.Fail(400, "invalid-paths")
			}
			for name, revision := range m {
				if !model.ID.MatchString(name) || revision < 1 {
					return model.Fail(400, "invalid-paths")
				}
			}
		}
		keys := targetKeys(domain, v.Targets)
		for _, l := range limits {
			if l.Ingress == v.Ingress {
				keys = append(keys, "binding/"+domain+l.Pool)
			}
		}
		if err := tx.PrefetchEligibility(keys); err != nil {
			return err
		}
		covered := map[string]bool{}
		for _, l := range limits {
			if l.Ingress != v.Ingress {
				continue
			}
			var binding registry.Binding
			if err := tx.Read("binding/"+domain+l.Pool, &binding); err != nil {
				return err
			}
			covered[binding.ID] = true
			if !binding.Allowed(now) || len(v.Targets[binding.ID]) == 0 {
				return model.Fail(409, "target-unavailable")
			}
		}
		if len(covered) != len(v.Targets) {
			return model.Fail(409, "unbound-target")
		}
		if err := s.ValidateTargets(tx, domain, v.Targets, now); err != nil {
			return err
		}
		if indexed {
			key := "region-path/" + domain + id + "/" + v.Ingress
			var prev PathReport
			if err := tx.Read(key, &prev); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			if !v.follows(prev, projection.Applied, now) {
				return model.Fail(412, "stale-paths")
			}
			if model.Hash(prev) != model.Hash(v) {
				tx.Put(key, v)
				prev.At = v.At
				if model.Hash(prev) == model.Hash(v) {
					tx.KeepEligibility(key)
				}
			}
			return nil
		}
		key := "paths/" + domain + id
		old := pathSet{}
		if err := tx.Read(key, &old); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		prev := old[v.Ingress]
		if !v.follows(prev, projection.Applied, now) {
			return model.Fail(412, "stale-paths")
		}
		if model.Hash(prev) != model.Hash(v) {
			old[v.Ingress] = v
			tx.Put(key, old)
		}
		return nil
	})
}

func targetKeys(domain string, targets map[string]map[string]int64) []string {
	keys := make([]string, 0, len(targets)*2)
	for id := range targets {
		keys = append(keys, "fleet/"+domain+id, "compute/cluster/"+domain+id)
	}
	return keys
}
func (p Plan) readPaths(tx *store.Tx, rows *pathSet) error {
	if !indexedRegions(p) {
		return tx.Read("paths/"+p.key(), rows)
	}
	prefix := "region-path/" + p.key() + "/"
	keys := []string{}
	routes := p.routes()
	for ingress := range routes {
		keys = append(keys, prefix+ingress)
	}
	if err := tx.PrefetchEligibility(keys); err != nil {
		return err
	}
	*rows = pathSet{}
	for ingress := range routes {
		var row PathReport
		if err := tx.Read(prefix+ingress, &row); err != nil {
			return err
		}
		if row.Ingress != ingress {
			return model.Fail(409, "route-unconfirmed")
		}
		(*rows)[ingress] = row
	}
	return nil
}

func (s *Service) checkPaths(tx *store.Tx, p Plan) error {
	if len(p.Policy.Regional) == 0 {
		return nil
	}
	missing := model.Fail(409, "route-unconfirmed")
	var rows pathSet
	if err := p.readPaths(tx, &rows); errors.Is(err, store.Missing) {
		return missing
	} else if err != nil {
		return err
	}
	var policy struct{ Version int64 }
	if err := tx.Read("routing/policy/"+p.Domain, &policy); err != nil {
		return err
	}
	now := s.Now().Unix()
	if s.ValidateTargets == nil {
		return missing
	}
	digest := model.Hash(p.Decision)
	keys := []string{}
	for _, row := range rows {
		keys = append(keys, targetKeys(p.Domain, row.Targets)...)
	}
	if err := tx.PrefetchEligibility(keys); err != nil {
		return err
	}
	available := 0
	for ingress, routes := range p.routes() {
		v := rows[ingress]
		if v.At > now || now-v.At >= PathTTL || v.Policy != policy.Version || v.Plan != digest || !slices.Equal(v.Routes, routes) ||
			p.Applied > 0 && !v.forAppliedPlan() && now-p.Applied >= PathTTL || !v.validOutage(s.StrictObservations, p.Applied) {
			return missing
		}
		available += len(routes) - len(v.Unavailable)
		if err := s.ValidateTargets(tx, p.Domain, v.Targets, now); err != nil {
			return err
		}
	}
	if available == 0 {
		return missing
	}
	return nil
}
