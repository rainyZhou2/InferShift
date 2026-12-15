package routing

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
)

func (p *Plane) probeTarget(ctx context.Context, n Node) bool {
	if p.cfg.ReadinessTimeoutMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(p.cfg.ReadinessTimeoutMS)*time.Millisecond)
		defer cancel()
	}
	b := p.cfg.Backends[n.ID]
	b.Revision = n.Revision
	return p.healthy(ctx, b, n.TokenizerDigest) &&
		(b.Chat == nil || p.catalogMatches(ctx, b, n.TokenizerDigest)) && ctx.Err() == nil
}

func (p *Plane) probeAll(ctx context.Context, nodes []Node) []bool {
	ready := make([]bool, len(nodes))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(8, len(nodes)) {
		wg.Go(func() {
			for i := range jobs {
				ready[i] = p.probeTarget(ctx, nodes[i])
			}
		})
	}
send:
	for i := range nodes {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	wg.Wait()
	return ready
}

// New samples and signatures may refresh an unchanged deployment. Direct
// Apply and dry runs cannot establish the required continuous attestation.
func (p *Plane) continuous(ctx context.Context, s *Snapshot) bool {
	old := p.state.Load()
	if old == nil || old.verifiedUntil <= p.now().Unix() || s.Until == 0 || old.PlanID != s.PlanID || old.Trust != s.Trust || old.Quota != s.Quota ||
		old.mark() != s.mark() || !slices.Equal(old.Bindings, s.Bindings) || !maps.Equal(old.verified, s.verified) {
		return false
	}
	if s.Permit != nil && (old.Permit == nil || old.Permit.Resources != s.Permit.Resources || old.Permit.Atomic != s.Permit.Atomic) {
		return false
	}
	return p.current(ctx, old)
}

func (p *Plane) probe(ctx context.Context, v *control.PathReport, s *Snapshot) error {
	missing := model.Fail(412, "route-unconfirmed")
	s.verified = make(map[string]platform.Target)
	s.verifiedUntil = s.Until
	expected := 0
	for _, names := range v.Targets {
		expected += len(names)
	}
	nodes := make([]Node, 0, len(s.Nodes))
	for _, n := range s.Nodes {
		if _, ok := v.Targets[n.Cluster][n.ID]; !ok {
			continue
		}
		if _, duplicate := s.verified[n.ID]; duplicate || v.Targets[n.Cluster][n.ID] != n.Revision {
			return missing
		}
		target := n.Target
		s.verifiedUntil = min(s.verifiedUntil, target.Until)
		target.Until = 0
		s.verified[n.ID] = target
		nodes = append(nodes, n)
	}
	if len(nodes) == 0 || len(nodes) != expected {
		return missing
	}
	ready := p.probeAll(ctx, nodes)
	if err := ctx.Err(); err != nil {
		return err
	}
	now := p.now().Unix()
	down := map[string]bool{}
	for i, n := range nodes {
		if n.Until <= now {
			return missing
		}
		if !ready[i] {
			if p.cfg.ReadinessTimeoutMS == 0 || !v.Serving {
				return missing
			}
			p.recordHealth(Path{Target: n.ID}, false)
		}
	}
	p.mu.Lock()
	for _, n := range nodes {
		if p.breakers[n.ID].OpenUntil > now {
			down[n.Pool] = true
		}
	}
	p.mu.Unlock()
	if len(down) > 0 {
		if p.cfg.ReadinessTimeoutMS == 0 || !p.continuous(ctx, s) {
			return missing
		}
		// Never reweight a partial cohort or splice split stages around an outage.
		v.Serving = false
		for _, b := range s.Bindings {
			if down[b.Limit.Pool] {
				v.Unavailable = append(v.Unavailable, b.Limit.Route())
			}
		}
		nodes = slices.DeleteFunc(nodes, func(n Node) bool { return down[n.Pool] })
	}
	s.Nodes = nodes
	return nil
}
