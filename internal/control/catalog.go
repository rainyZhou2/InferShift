package control

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type Manifest struct {
	Snapshot, Policy, Calibration               string
	Revision, PolicyVersion, CalibrationVersion int64
}

func (m Manifest) matches(e model.Evaluation) bool {
	return m.Snapshot == e.Snapshot && m.Policy == e.Policy && m.Calibration == e.Calibration
}

func validUpdate(previous, next int64, prevHash, nextHash string) bool {
	return next > previous || next == previous && prevHash == nextHash
}

func Publish(ctx context.Context, db store.Backend, b planner.Bundle) (Manifest, error) {
	var m Manifest
	err := store.Update(ctx, db, func(tx *store.Tx) error {
		var err error
		m, err = PublishInTx(tx, b)
		return err
	})
	return m, err
}
func PublishInTx(tx *store.Tx, b planner.Bundle) (Manifest, error) {
	if reason := b.Validate(); reason != "" {
		return Manifest{}, model.Fail(400, reason)
	}
	m := Manifest{model.Hash(b.Snapshot), model.Hash(b.Policy), model.Hash(b.Calibration), b.Snapshot.Revision, b.Policy.Revision, b.Calibration.Revision}
	err := publish(tx, b, m)
	return m, err
}

func publish(tx *store.Tx, b planner.Bundle, m Manifest) error {
	domain := b.Tenant + "/" + b.Scope + "/"
	if len(model.Canonical(b)) > 32<<20 {
		return model.Fail(422, "bundle-too-large")
	}
	if b.Policy.Guarded {
		var tenant string
		k := "scopes/" + b.Scope
		err := tx.Read(k, &tenant)
		if err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if tenant != "" && tenant != b.Tenant {
			return model.Fail(409, "scope-conflict")
		}
		tx.Put(k, b.Tenant)
	}
	var old Manifest
	k := "current/" + domain
	err := tx.Read(k, &old)
	if err == nil {
		if old == m {
			return nil
		}
		if m.Revision <= old.Revision ||
			!validUpdate(old.PolicyVersion, m.PolicyVersion, old.Policy, m.Policy) ||
			!validUpdate(old.CalibrationVersion, m.CalibrationVersion, old.Calibration, m.Calibration) {
			return model.Fail(409, "stale-input")
		}
	} else if !errors.Is(err, store.Missing) {
		return err
	}
	tx.Put("inputs/"+domain+m.Snapshot, b.Snapshot)
	tx.Put("inputs/"+domain+m.Policy, b.Policy)
	tx.Put("inputs/"+domain+m.Calibration, b.Calibration)
	tx.Put("signal/"+domain+"catalog", true)
	tx.Put(k, m)
	return nil
}

func (s *Service) Inputs(ctx context.Context, p Plan) (planner.Bundle, error) {
	e := p.Request
	k := "inputs/" + p.Domain
	tenant, _, _ := strings.Cut(p.Domain, "/")
	b := planner.Bundle{Scope: e.Scope, Tenant: tenant}
	var err error
	if b.Snapshot, err = store.Get[planner.Snapshot](ctx, s.DB, k+e.Snapshot); err != nil {
		return b, err
	}
	if b.Policy, err = store.Get[planner.Policy](ctx, s.DB, k+e.Policy); err != nil {
		return b, err
	}
	b.Calibration, err = store.Get[planner.Calibration](ctx, s.DB, k+e.Calibration)
	return b, err
}

func (s *Service) Compute(ctx context.Context, key string) error {
	p, err := store.Get[Plan](ctx, s.DB, "plans/"+key)
	if err != nil || p.State != "PENDING" {
		return err
	}
	now := s.Now()
	start := now
	r := planner.Unknown(p.Request, p.ID, now, "missing-input")
	b, err := s.Inputs(ctx, p)
	if err != nil && !errors.Is(err, store.Missing) {
		return err
	}
	if err == nil {
		if p.Request.Mode == "Replay" {
			start = time.Unix(b.Snapshot.AsOf, 0)
		}
		existing := map[string]planner.Budget{}
		excluded := map[string]bool{}
		var sources map[string]string
		if p.Request.Mode != "Replay" {
			var pools []string
			for _, pool := range b.Snapshot.Pools {
				pools = append(pools, pool.ID)
			}
			if p.Request.Mode == "Advisory" {
				excluded, sources, err = s.advisoryPools(ctx, p.Domain, pools, now.Unix())
			} else {
				excluded, err = registry.Excluded(ctx, s.DB, p.Domain, pools, now.Unix(), requireBinding(p.Request.Mode))
			}
			if err != nil {
				return err
			}
			if p.Previous != nil {
				for _, pool := range b.Snapshot.Pools {
					if p.Previous.Held["pool-rate/"+pool.ID] > 0 || b.Policy.Regional[pool.Ingress] != "" && slices.Contains(p.Previous.Ingresses, pool.Ingress) {
						excluded[pool.ID] = true
					}
				}
			}
			existing, err = s.budgets(ctx, b)
			if err != nil {
				return err
			}
		}
		calc, cancel := context.WithTimeout(ctx, 30*time.Second)
		r = planner.EvaluateEligible(calc, p.Request, p.ID, b, existing, start, excluded)
		cancel()
		if p.Request.AtomicShards && !s.supportsAtomic(b) {
			r = planner.Unknown(p.Request, p.ID, now, "atomic-shards-unavailable")
		}
		if len(sources) > 0 {
			r.Evidence.PoolSources = sources
			r.Decision.Proof = model.Hash(r.Evidence)
		}
	}
	if len(model.Canonical(r.Evidence)) > 16<<20 {
		r = planner.Unknown(p.Request, p.ID, now, "evidence-too-large")
	}
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var plan Plan
		if err := tx.Read("plans/"+key, &plan); err != nil || plan.State != "PENDING" {
			return err
		}
		result := r
		if p.Request.Mode != "Replay" && r.Decision.Verdict == "CANDIDATE" {
			var current Manifest
			if err := tx.Read("current/"+p.Domain, &current); err != nil {
				return err
			}
			if !current.matches(p.Request) || s.Now().Unix() >= b.Until() {
				result = planner.Unknown(p.Request, p.ID, now, "stale-snapshot")
			} else if p.Request.Mode == "Guarded" {
				if err := checkSources(tx, p.Domain, b.Snapshot, s.Now().Unix(), b.Policy.MaxSkewMS); err != nil {
					var f *model.Fault
					if !errors.As(err, &f) && !errors.Is(err, store.Missing) {
						return err
					}
					result = planner.Unknown(p.Request, p.ID, now, "topology-pending")
				}
			}
		}
		if p.Request.Mode == "Guarded" && s.StrictObservations && len(b.Snapshot.Sources) == 0 && !b.Policy.AllowStatic && result.Decision.Verdict == "CANDIDATE" {
			result = planner.Unknown(p.Request, p.ID, now, "topology-required")
		}
		if p.Request.Mode == "Guarded" && s.StrictObservations && b.Policy.Observer == "" {
			result = planner.Unknown(p.Request, p.ID, now, "observer-required")
		}
		if p.Request.Mode == "Shadow" {
			if err := s.bindShadow(tx, p, &result); err != nil {
				return err
			}
		}
		if p.Previous != nil {
			result.Evidence.Previous = p.Previous
			result.Decision.Proof = model.Hash(result.Evidence)
		}
		if len(model.Canonical(result.Evidence)) > 16<<20 {
			result = planner.Unknown(p.Request, p.ID, now, "evidence-too-large")
		}
		plan.Decision = result.Decision
		proof := result.Evidence
		state := plan.Decision.Verdict
		if state == "CANDIDATE" {
			state = "PROPOSED"
			t, _ := time.Parse(time.RFC3339, plan.Decision.Until)
			plan.Expires = t.Unix()
			if p.Request.Mode == "Guarded" {
				plan.Policy = b.Policy
				plan.SourceCount = len(b.Snapshot.Sources)
				plan.Observed = plan.SourceCount > 0
				plan.Charges = proof.Charges
				plan.Config = proof.Config
				plan.Ceilings = map[string]int64{}
				for k := range plan.Charges {
					plan.Ceilings[k] = proof.Capacity[k]
				}
				if err := prepareRegions(tx, plan, b.Snapshot); err != nil {
					return err
				}
				tx.Put("watch/"+key, true)
			}
		}
		tx.Put("proof/"+p.Domain+plan.Decision.Proof, proof)
		tenant, _, _ := strings.Cut(plan.Domain, "/")
		var pending int
		if err := tx.Read("pending/"+tenant, &pending); err != nil {
			return err
		}
		if pending <= 0 {
			return store.Conflict
		}
		tx.Put("pending/"+tenant, pending-1)
		tx.Delete("plan/" + key)
		s.save(tx, &plan, state, "planner", "compute", plan.Decision.Proof)
		return nil
	})
}
