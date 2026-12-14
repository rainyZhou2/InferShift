package control

import (
	"context"
	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
)

func (s *Service) Preview(ctx context.Context, a Identity, requestID, pool string) (planner.Result, error) {
	var empty planner.Result
	if a.Role != "operator" && a.Role != "sre" {
		return empty, model.Fail(403, "forbidden")
	}
	m, b, err := s.Current(ctx, a)
	if err != nil {
		return empty, err
	}
	e := model.Evaluation{RequestID: requestID, Scope: a.Scope, Snapshot: m.Snapshot, Policy: m.Policy, Calibration: m.Calibration, Failed: []string{pool}, Horizon: 300, Mode: "Advisory"}
	for _, class := range b.Policy.Classes {
		e.Demand += class.Demand
	}
	if !e.Valid() {
		return empty, model.Fail(400, "invalid-evaluation")
	}
	var ids []string
	for _, v := range b.Snapshot.Pools {
		ids = append(ids, v.ID)
	}
	now := s.Now()
	excluded, sources, err := s.advisoryPools(ctx, a.domain(), ids, now.Unix())
	if err != nil {
		return empty, err
	}
	existing, err := s.budgets(ctx, b)
	if err != nil {
		return empty, err
	}
	result := planner.EvaluateEligible(ctx, e, requestID, b, existing, now, excluded)
	if len(sources) > 0 {
		result.Evidence.PoolSources = sources
		result.Decision.Proof = model.Hash(result.Evidence)
	}
	if len(model.Canonical(result.Evidence)) > 16<<20 {
		result = planner.Unknown(e, requestID, now, "evidence-too-large")
	}
	return result, ctx.Err()
}

func requireBinding(mode string) bool { return mode == "Guarded" || mode == "Shadow" }

func (s *Service) advisoryPools(ctx context.Context, domain string, pools []string, now int64) (map[string]bool, map[string]string, error) {
	return registry.Eligibility(ctx, s.DB, domain, pools, now, requireBinding("Advisory"))
}
