package workflow

import (
	"context"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type stepView struct {
	Evidence         StepEvidence
	Preview          *model.Decision   `json:",omitempty"`
	Proof            *planner.Evidence `json:",omitempty"`
	Sample, Readback *fleet.Sample     `json:",omitempty"`
}

func readStep(ctx context.Context, s *control.Service, a control.Identity, id, rid string) (stepView, error) {
	var out stepView
	if !model.ID.MatchString(id) || !model.ID.MatchString(rid) {
		return out, model.Fail(400, "invalid-id")
	}
	key := platform.Domain(a) + id
	v, err := store.Get[Execution](ctx, s.DB, "runs/"+key)
	if err != nil {
		return out, err
	}
	i := slices.IndexFunc(v.Evidence, func(r StepEvidence) bool { return r.RequestID == rid })
	if i < 0 {
		return out, store.Missing
	}
	r := v.Evidence[i]
	out.Evidence = r
	mismatch := model.Fail(503, "step-evidence-mismatch")
	if r.DecisionDigest != "" {
		dec, err := store.Get[model.Decision](ctx, s.DB, "flow-preview/"+key+"/"+rid)
		if err != nil {
			return out, err
		}
		if model.Hash(dec) != r.DecisionDigest || dec.Proof != r.Proof {
			return out, mismatch
		}
		out.Preview = &dec
		proof, err := s.Evidence(ctx, a, r.Proof)
		if err != nil {
			return out, err
		}
		if model.Hash(proof) != r.Proof {
			return out, mismatch
		}
		out.Proof = &proof
	}
	out.Sample, err = readSample(ctx, s.DB, key, r.SampleDigest)
	if err != nil {
		return out, err
	}
	if !r.planAction() {
		out.Readback, err = readSample(ctx, s.DB, key, r.Readback)
	}
	return out, err
}

func readSample(ctx context.Context, db store.Backend, key, digest string) (*fleet.Sample, error) {
	if digest == "" {
		return nil, nil
	}
	m, err := store.Get[fleet.Sample](ctx, db, "flow-sample/"+key+"/"+digest)
	if err != nil {
		return nil, err
	}
	if model.Hash(m) != digest {
		return nil, model.Fail(503, "step-evidence-mismatch")
	}
	return &m, nil
}
