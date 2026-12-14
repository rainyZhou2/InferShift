package control

import (
	"context"
	"errors"
	registry "infershift/internal/fleet"
	"infershift/internal/limits"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"infershift/internal/topology"
	"maps"
)

type SurveyChange struct{ RequestID, Action, Snapshot, Digest string }
type proposed struct {
	Preview  topology.Preview
	Snapshot planner.Snapshot
}

func (s *Service) RecordTopology(ctx context.Context, a Identity, v topology.Reading) (model.Operation, error) {
	if a.Role != "observer" {
		return model.Operation{}, model.Fail(403, "forbidden")
	}
	if !v.Valid(v.Watermark) || len(model.Canonical(v)) > 300000 {
		return model.Operation{}, model.Fail(400, "invalid-topology")
	}
	hash := model.Hash(v)
	return s.submit(ctx, a, "topology", v.RequestID, hash, true, func(tx *store.Tx) (model.Operation, error) {
		d := a.domain()
		var c registry.Cluster
		if err := tx.Read("fleet/"+d+v.Cluster, &c); err != nil {
			return model.Operation{}, err
		}
		if v.Pool != c.Pool || a.Subject != c.Source || c.State == "RETIRED" {
			return model.Operation{}, model.Fail(403, "wrong-observer")
		}
		key := "survey/" + d + v.Pool
		var prior topology.Reading
		if err := tx.Read(key, &prior); err != nil && !errors.Is(err, store.Missing) {
			return model.Operation{}, err
		}
		if !v.Valid(s.Now().Unix()) || v.Generation != c.Generation || v.Watermark < c.Changed || prior.Cluster == v.Cluster && (prior.Generation > v.Generation || prior.Generation == v.Generation && (prior.Sequence >= v.Sequence || prior.Watermark > v.Watermark)) {
			return model.Operation{}, model.Fail(412, "stale-survey")
		}
		op := model.Operation{ID: model.NewID(), State: "OBSERVED", Version: v.Sequence, Evidence: hash}
		tx.Put(key, v)
		if prior.Cluster == v.Cluster && prior.Generation == v.Generation && prior.Binding() == v.Binding() && prior.SkewMS >= v.SkewMS && maps.Equal(prior.Resources, v.Resources) {
			tx.KeepEligibility(key)
		}
		tx.Put("survey-active/"+d, true)
		tx.Put("ops/"+d+op.ID, op)
		return op, nil
	})
}

func staticAllowed(tx *store.Tx, d string) error {
	active, err := tx.AnyAfterMarker("survey/"+d, "survey-active/"+d)
	if err != nil {
		return err
	}
	if active {
		return model.Fail(409, "topology-pending")
	}
	return nil
}
func checkSources(tx *store.Tx, d string, snap planner.Snapshot, now, skew int64) error {
	if len(snap.Sources) == 0 {
		return staticAllowed(tx, d)
	}
	keys := []string{}
	for _, pool := range snap.Pools {
		keys = append(keys, "survey/"+d+pool.ID, "fleet/"+d+snap.Sources[pool.ID].Cluster)
	}
	if err := tx.PrefetchEligibility(keys); err != nil {
		return err
	}
	for _, pool := range snap.Pools {
		var v topology.Reading
		if err := tx.Read("survey/"+d+pool.ID, &v); err != nil {
			return err
		}
		var c registry.Cluster
		if err := tx.Read("fleet/"+d+v.Cluster, &c); err != nil {
			return err
		}
		if c.Generation != v.Generation || c.Pool != v.Pool || !v.Compatible(snap, pool, now, skew) {
			return model.Fail(409, "topology-drift")
		}
	}
	return nil
}

func (s *Service) Survey(ctx context.Context, a Identity, x SurveyChange) (topology.Preview, error) {
	var result topology.Preview
	if !model.ID.MatchString(x.RequestID) || !model.Digest.MatchString(x.Snapshot) || x.Action != "PREVIEW" && x.Action != "PUBLISH" || x.Action == "PUBLISH" && !model.Digest.MatchString(x.Digest) {
		return result, model.Fail(400, "invalid-survey")
	}
	if x.Action == "PUBLISH" && a.Role != "approver" || x.Action == "PREVIEW" && a.Role != "sre" {
		return result, model.Fail(403, "forbidden")
	}
	d := a.domain()
	op, err := s.submit(ctx, a, "survey", x.RequestID, model.Hash(x), true, func(tx *store.Tx) (model.Operation, error) {
		var current Manifest
		if err := tx.Read("current/"+d, &current); err != nil {
			return model.Operation{}, err
		}
		if x.Snapshot != current.Snapshot {
			return model.Operation{}, model.Fail(412, "stale-snapshot")
		}
		b := planner.Bundle{Tenant: a.Tenant, Scope: a.Scope}
		for id, dst := range map[string]any{current.Snapshot: &b.Snapshot, current.Policy: &b.Policy, current.Calibration: &b.Calibration} {
			if err := tx.Read("inputs/"+d+id, dst); err != nil {
				return model.Operation{}, err
			}
		}
		now := s.Now().Unix()
		var q proposed
		if x.Action == "PREVIEW" {
			if len(b.Snapshot.Pools) > planner.MaxPools {
				return model.Operation{}, model.Fail(422, "cell-too-large")
			}
			base := b.Snapshot
			if b.Snapshot.Baseline != "" {
				base = planner.Snapshot{}
				if err := tx.Read("inputs/"+d+b.Snapshot.Baseline, &base); err != nil {
					return model.Operation{}, err
				}
				if model.Hash(base) != b.Snapshot.Baseline || base.Baseline != "" {
					return model.Operation{}, model.Fail(409, "invalid-baseline")
				}
			}
			keys := []string{}
			for _, pool := range base.Pools {
				keys = append(keys, "survey/"+d+pool.ID)
			}
			if err := tx.Prefetch(keys); err != nil {
				return model.Operation{}, err
			}
			rows := map[string]topology.Reading{}
			for _, pool := range base.Pools {
				var v topology.Reading
				if err := tx.Read("survey/"+d+pool.ID, &v); err != nil {
					return model.Operation{}, err
				}
				rows[pool.ID] = v
			}
			var err error
			q.Snapshot, q.Preview, err = topology.Assemble(base, b.Snapshot, rows, now, b.Policy.MaxSkewMS)
			if err != nil {
				return model.Operation{}, err
			}
			q.Preview.Requester = a.Subject
			var prior proposed
			k := "proposal/" + d + q.Preview.Digest
			if err = tx.Read(k, &prior); err == nil {
				q = prior
			} else if errors.Is(err, store.Missing) {
				tx.Put(k, q)
			} else {
				return model.Operation{}, err
			}
		} else {
			if err := tx.Read("proposal/"+d+x.Digest, &q); err != nil {
				return model.Operation{}, err
			}
			if q.Preview.Requester == a.Subject || q.Preview.Snapshot != current.Snapshot || q.Preview.Digest != x.Digest || model.Hash(q.Snapshot) != x.Digest {
				return model.Operation{}, model.Fail(409, "approval-conflict")
			}
			used, err := limits.Usage(tx, d)
			if err != nil {
				return model.Operation{}, err
			}
			if used.RPS > 0 || used.InFlight > 0 {
				return model.Operation{}, model.Fail(409, "active-reservation")
			}
		}
		b.Snapshot = q.Snapshot
		if reason := b.Validate(); reason != "" {
			return model.Operation{}, model.Fail(422, reason)
		}
		if b.Until() <= now || b.Policy.Guarded && b.Until()-now < b.Policy.VerificationSec() || len(model.Canonical(b)) > 32<<20 {
			return model.Operation{}, model.Fail(422, "unusable-input")
		}
		if err := checkSources(tx, d, b.Snapshot, now, b.Policy.MaxSkewMS); err != nil {
			return model.Operation{}, err
		}
		if x.Action == "PUBLISH" {
			current.Snapshot = q.Preview.Digest
			current.Revision = q.Snapshot.Revision
			if err := publish(tx, b, current); err != nil {
				return model.Operation{}, err
			}
			tx.Put("approval/"+d+x.Digest, struct {
				Actor   string
				At      int64
				Command SurveyChange
			}{a.Subject, now, x})
		}
		op := model.Operation{ID: model.NewID(), State: x.Action, Version: q.Snapshot.Revision, Evidence: q.Preview.Digest}
		tx.Put("ops/"+d+op.ID, op)
		return op, nil
	})
	if err != nil {
		return result, err
	}
	q, err := store.Get[proposed](ctx, s.DB, "proposal/"+d+op.Evidence)
	return q.Preview, err
}
func (s *Service) Proposal(ctx context.Context, a Identity, id string) (topology.Preview, error) {
	if !model.Digest.MatchString(id) {
		return topology.Preview{}, model.Fail(400, "invalid-digest")
	}
	q, err := store.Get[proposed](ctx, s.DB, "proposal/"+a.domain()+id)
	return q.Preview, err
}
