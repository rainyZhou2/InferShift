package insights

import (
	"context"
	"maps"
	"slices"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/simulation"
)

func candidateInputs(ctx context.Context, s *control.Service, a control.Identity, x simulation.Experiment) (control.Manifest, planner.Bundle, *simulation.Candidate, error) {
	var manifest control.Manifest
	var b planner.Bundle
	ref := x.Candidate
	if !model.ID.MatchString(ref.RequestID) || !model.ID.MatchString(ref.PlanID) || !model.Digest.MatchString(ref.Digest) {
		return manifest, b, nil, model.Fail(400, "invalid-candidate-replay")
	}
	plan, err := s.Decision(ctx, a, ref.RequestID)
	if err != nil {
		return manifest, b, nil, err
	}
	if plan.Domain != platform.Domain(a) || plan.ID != ref.PlanID || plan.Request.Scope != a.Scope || plan.Decision.Verdict != "CANDIDATE" || ref.Digest != model.Hash(plan.Decision) || !model.Digest.MatchString(plan.Decision.Proof) {
		return manifest, b, nil, model.Fail(409, "candidate-mismatch")
	}
	proof, err := s.Evidence(ctx, a, plan.Decision.Proof)
	if err != nil {
		return manifest, b, nil, err
	}
	b, err = s.Inputs(ctx, plan)
	if err != nil {
		return manifest, b, nil, err
	}
	c, err := simulation.BindCandidate(ctx, b, x, plan.Request, planner.Result{Decision: plan.Decision, Evidence: proof})
	if err != nil {
		return manifest, b, nil, err
	}
	manifest = control.Manifest{Snapshot: plan.Request.Snapshot, Policy: plan.Request.Policy, Calibration: plan.Request.Calibration, Revision: b.Snapshot.Revision, PolicyVersion: b.Policy.Revision, CalibrationVersion: b.Calibration.Revision}
	return manifest, b, c, nil
}

type candidatePreview struct {
	RequestID, PlanID, Digest, Snapshot, Proof string
	Failed                                     []string
	Classes, Pools, Domains                    []string
}

func previewCandidate(ctx context.Context, s *control.Service, a control.Identity, id string) (candidatePreview, error) {
	p, err := s.Decision(ctx, a, id)
	if err != nil {
		return candidatePreview{}, err
	}
	d := p.Decision
	if d.Verdict != "CANDIDATE" || p.Domain != platform.Domain(a) || d.PlanID != p.ID || d.RequestID != id || p.Request.Scope != a.Scope || !model.Digest.MatchString(d.Proof) {
		return candidatePreview{}, model.Fail(409, "candidate-mismatch")
	}
	b, err := s.Inputs(ctx, p)
	if err != nil {
		return candidatePreview{}, err
	}
	if !b.Binds(p.Request) {
		return candidatePreview{}, model.Fail(409, "candidate-mismatch")
	}
	out := candidatePreview{RequestID: id, PlanID: p.ID, Digest: model.Hash(d), Snapshot: d.Snapshot, Proof: d.Proof, Failed: p.Request.Failed, Domains: slices.Sorted(maps.Keys(b.Snapshot.Graph))}
	for _, pool := range b.Snapshot.Pools {
		out.Pools = append(out.Pools, pool.ID)
	}
	for _, class := range b.Policy.Classes {
		if class.Session == "new" || class.Session == "replayable" {
			out.Classes = append(out.Classes, class.Name)
		}
	}
	return out, nil
}
