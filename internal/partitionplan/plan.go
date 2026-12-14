// Package partitionplan evaluates frozen read-only inputs. Its output has no
// grant, installation or transaction semantics.
package partitionplan

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
)

// Existing contains the unpartitioned ledger, including explicit zero balances.
// Shares is keyed first by physical resource, then by owning ingress.
type Input struct {
	Bundle   planner.Bundle
	Request  model.Evaluation
	Existing map[string]planner.Budget
	Shares   map[string]map[string]planner.Budget
}

type Result struct {
	Verdict, Reason                            string
	FrozenDigest                               string
	Assigned, Unassigned, Interrupted, Charges map[string]int64
	Shards                                     []Shard
}

type Shard struct {
	Pools   []string
	Limits  []model.Limit
	Charges map[string]int64
	Proofs  map[string]string
}

type component struct {
	b        planner.Bundle
	existing map[string]planner.Budget
	owners   map[string]string
	shard    Shard
}

func unknown(reason string) Result { return Result{Verdict: "UNKNOWN", Reason: reason} }

func policyKey(b planner.Bundle) string { return "policy/" + b.Tenant + "/" + b.Scope }

func available(cap int64, prior planner.Budget) int64 {
	if prior.Used > 0 {
		cap = min(cap, prior.Ceiling)
	}
	return max(0, cap-prior.Used)
}

// Evaluate checks every partition against a single frozen input. Cancellation
// and incomplete evidence discard the entire candidate, including prior rounds.
func Evaluate(ctx context.Context, in Input, now time.Time, workers int) Result {
	if ctx.Err() != nil {
		return unknown("cancelled")
	}
	if workers < 1 || workers > 64 {
		return unknown("worker-bound")
	}
	groups, reason := in.partition(ctx, now)
	if reason != "" {
		return unknown(reason)
	}
	b := in.Bundle
	policy := policyKey(b)
	left := available(b.Policy.MaxRPS, in.Existing[policy])
	classes := slices.Clone(b.Policy.Classes)
	slices.SortFunc(classes, func(a, b planner.Class) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), cmp.Compare(a.Name, b.Name))
	})
	result := Result{Verdict: "BLOCKED", Assigned: map[string]int64{}, Unassigned: map[string]int64{}, Interrupted: map[string]int64{}, Charges: map[string]int64{}, Shards: []Shard{}}
	for _, a := range classes {
		demand := a.Demand
		if a.Session == "external-effect" || a.Session == "interrupted" {
			result.Interrupted[a.Name] = a.Demand
		} else if left > 0 {
			proposals := propose(ctx, groups, in.Request, a, now, workers)
			if ctx.Err() != nil {
				return unknown("cancelled")
			}
			for i, p := range proposals {
				if p.Decision.Verdict == "UNKNOWN" {
					return unknown(p.Decision.Reasons[0])
				}
				if p.Decision.Verdict == "BLOCKED" || left == 0 || demand == 0 {
					continue
				}
				offer := p.Evidence.Charges[policy]
				if allowance := min(left, demand); offer > allowance {
					// Re-solve the boundary shard so retry and concurrency rounding are
					// recomputed by the authoritative planner.
					local := a
					local.Demand = allowance
					p = groups[i].evaluate(ctx, in.Request, local, now)
					offer = p.Evidence.Charges[policy]
				}
				if p.Decision.Verdict != "CANDIDATE" || offer <= 0 || offer > min(left, demand) || !groups[i].accept(p, a.Name) {
					return unknown("proposal-mismatch")
				}
				left -= offer
				demand -= offer
				result.Verdict = "CANDIDATE"
			}
		}
		result.Assigned[a.Name], result.Unassigned[a.Name] = a.Demand-demand, demand
	}
	if ctx.Err() != nil {
		return unknown("cancelled")
	}
	if !in.review(groups, &result) {
		return unknown("global-review-failed")
	}
	result.FrozenDigest = model.Hash([]any{in.Request, in.Bundle.Tenant, in.Existing, in.Shares})
	if ctx.Err() != nil {
		return unknown("cancelled")
	}
	return result
}

func propose(ctx context.Context, groups []component, e model.Evaluation, a planner.Class, now time.Time, workers int) []planner.Result {
	results := make([]planner.Result, len(groups))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(len(groups), workers) {
		wg.Go(func() {
			for i := range jobs {
				results[i] = groups[i].evaluate(ctx, e, a, now)
			}
		})
	}
	for i := range groups {
		select {
		case jobs <- i:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return nil
		}
	}
	close(jobs)
	wg.Wait()
	return results
}

func (g *component) evaluate(ctx context.Context, e model.Evaluation, a planner.Class, now time.Time) planner.Result {
	b := g.b
	b.Policy.Classes = []planner.Class{a}
	b.Snapshot.UpstreamRPS = a.Demand
	e.Demand = a.Demand
	e.Snapshot, e.Policy, e.Calibration = model.Hash(b.Snapshot), model.Hash(b.Policy), model.Hash(b.Calibration)
	return planner.Evaluate(ctx, e, g.shard.Pools[0], b, g.existing, now)
}

func (g *component) accept(p planner.Result, class string) bool {
	if len(p.Decision.Steps) == 0 || p.Decision.Proof != model.Hash(p.Evidence) {
		return false
	}
	step := p.Decision.Steps[0]
	g.shard.Limits = append(g.shard.Limits, step.Limits...)
	g.shard.Proofs[class] = p.Decision.Proof
	for k, n := range p.Evidence.Charges {
		prior, ok := g.existing[k]
		ceiling := p.Evidence.Capacity[k]
		if !ok || n <= 0 || n > available(ceiling, prior) {
			return false
		}
		g.shard.Charges[k] += n
		prior.Used += n
		prior.Ceiling = ceiling
		g.existing[k] = prior
	}
	return true
}

func (in Input) review(groups []component, out *Result) bool {
	seen := map[string]bool{}
	counts := map[string]int64{}
	owners := map[string]map[string]bool{}
	for _, g := range groups {
		routes := map[string]string{}
		for _, p := range g.b.Snapshot.Pools {
			routes[p.ID] = p.Ingress
		}
		for _, l := range g.shard.Limits {
			if seen[l.Route()] || l.RPS <= 0 || routes[l.Pool] != l.Ingress || l.InFlight <= 0 || l.Burst != 0 {
				return false
			}
			seen[l.Route()] = true
			counts[l.Class] += l.RPS
		}
		for k, n := range g.shard.Charges {
			if n <= 0 || n > model.MaxInt-out.Charges[k] {
				return false
			}
			if owner := g.owners[k]; owner != "" {
				if owners[k] == nil {
					owners[k] = map[string]bool{}
				}
				share := in.Shares[k][owner]
				if owners[k][owner] || n > available(share.Share, share) {
					return false
				}
				owners[k][owner] = true
			}
			out.Charges[k] += n
		}
		out.Shards = append(out.Shards, g.shard)
	}
	var total int64
	for _, class := range in.Bundle.Policy.Classes {
		if counts[class.Name] != out.Assigned[class.Name] || counts[class.Name]+out.Unassigned[class.Name] != class.Demand {
			return false
		}
		total += counts[class.Name]
		delete(counts, class.Name)
	}
	policy := policyKey(in.Bundle)
	if len(counts) != 0 || total != out.Charges[policy] || total > available(in.Bundle.Policy.MaxRPS, in.Existing[policy]) {
		return false
	}
	for k, r := range in.Bundle.Snapshot.Resources {
		prior := in.Existing[k]
		if r.Partition != "" {
			prior = planner.Budget{Partition: r.Partition, Share: model.MaxInt}
			for _, v := range in.Shares[k] {
				prior.Used += v.Used
			}
			prior.Ceiling = r.Capacity
		}
		if out.Charges[k] > available(in.Bundle.Snapshot.Ceiling(k, false, prior), prior) {
			return false
		}
	}
	return true
}
