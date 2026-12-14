package routing

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"

	"infershift/internal/control"
	"infershift/internal/gateway"
	"infershift/internal/model"
)

func (p *Plane) preflight(s *Snapshot) (control.PathReport, error) {
	now := p.now().Unix()
	out := control.PathReport{Ingress: p.cfg.Ingress, Plan: s.Plan, Policy: s.Policy.Version, At: s.At, Serving: s.Until > 0, Targets: map[string]map[string]int64{}}
	fail := model.Fail(412, "route-unconfirmed")
	if s.Domain != p.cfg.Domain || s.At > now || now-s.At >= control.PathTTL || s.PlanID != p.cfg.PlanID && p.cfg.PlanID != "follow" || !model.ID.MatchString(s.PlanID) {
		return out, fail
	}
	if err := p.validateBindings(s); err != nil {
		return out, err
	}
	type profile struct {
		model, class            string
		input, output, priority int64
	}
	profiles := map[profile]map[string]bool{}
	for _, b := range s.Bindings {
		if b.Limit.Ingress != p.cfg.Ingress {
			continue
		}
		k := profile{b.Model, b.Limit.Class, b.Input, b.Output, b.Priority}
		if profiles[k] == nil {
			profiles[k] = map[string]bool{}
		}
		profiles[k][b.Limit.Pool] = true
		out.Routes = append(out.Routes, b.Limit.Route())
	}
	if len(out.Routes) == 0 {
		return out, fail
	}
	for k, pools := range profiles {
		covered := false
		for _, c := range p.cfg.Clients {
			if c.Class != k.class || c.Model != k.model {
				continue
			}
			q := Query{RequestID: "probe", Version: c.Version, Mode: c.Mode, Model: c.Model, Origin: c.Origin, Input: k.input, Output: k.output, Priority: k.priority, Prefix: c.Prefix}
			if !p.coversPools(s, c, q, now, pools, out.Targets) {
				return out, fail
			}
			covered = true
		}
		if !covered {
			return out, fail
		}
	}
	return out, nil
}

// A client and request profile share one candidate set. Every pool must be
// routable in every distinct cohort bucket, including both stages of split PD.
func (p *Plane) coversPools(s *Snapshot, c Client, q Query, now int64, pools map[string]bool, targets map[string]map[string]int64) bool {
	nodes, _ := p.candidates(s, c, q, now)
	table := distribution(nodes, c)
	ids := map[string]bool{}
	for bucket, changed := range table.boundaries {
		if !changed {
			continue
		}
		found := map[string]bool{}
		r := p.scheduler.schedule(s.Policy, q, table.at(int64(bucket)), now, c.Versions)
		for _, path := range r.Paths {
			if !pools[path.Pool] {
				continue
			}
			found[path.Pool] = true
			ids[path.Target] = true
			if path.Decode != "" {
				ids[path.Decode] = true
			}
		}
		if len(found) != len(pools) {
			return false
		}
	}
	weights := map[string]int64{}
	for _, n := range nodes {
		if !ids[n.ID] {
			continue
		}
		weights[n.Pool+"/"+n.Cluster+"/"+n.Stage] += n.Weight
		if targets[n.Cluster] == nil {
			targets[n.Cluster] = map[string]int64{}
		}
		targets[n.Cluster][n.ID] = n.Revision
	}
	for _, weight := range weights {
		if weight != 100 {
			return false
		}
	}
	return len(weights) > 0
}

func (p *Plane) probe(ctx context.Context, v control.PathReport, snapshot *Snapshot) error {
	var wg sync.WaitGroup
	type probe struct {
		b      Backend
		digest string
	}
	digests := map[string]string{}
	for _, n := range snapshot.Nodes {
		digests[n.ID] = n.TokenizerDigest
	}
	jobs := make(chan probe)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for range 8 {
		wg.Go(func() {
			for job := range jobs {
				req, err := http.NewRequestWithContext(ctx, "GET", job.b.URL+"/health", nil)
				if err != nil {
					cancel()
					return
				}
				resp, err := p.transport.RoundTrip(req)
				if err != nil {
					cancel()
					return
				}
				resp.Body.Close()
				if resp.StatusCode < 200 || resp.StatusCode >= 300 || job.b.Chat != nil && !p.catalogMatches(ctx, job.b, job.digest) {
					cancel()
					return
				}
			}
		})
	}
	for _, m := range v.Targets {
		for id, rev := range m {
			b := p.cfg.Backends[id]
			b.Revision = rev
			select {
			case jobs <- probe{b, digests[id]}:
			case <-ctx.Done():
				close(jobs)
				wg.Wait()
				return ctx.Err()
			}
		}
	}
	close(jobs)
	wg.Wait()
	return ctx.Err()
}

func (s Snapshot) check(ingress string) gateway.Probe {
	q := gateway.Probe{Trust: s.Trust, Plan: s.Plan, Serving: s.Until > 0, Scope: strings.Split(s.Domain, "/")[1], Permit: s.Permit}
	for _, b := range s.Bindings {
		if b.Limit.Ingress == ingress {
			q.Bindings = append(q.Bindings, gateway.Binding{Config: b.Config, Limit: b.Limit})
		}
	}
	return q
}

func (p *Plane) catalogMatches(ctx context.Context, b Backend, digest string) bool {
	if !model.Digest.MatchString(digest) {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, "GET", b.URL+"/v1/models", nil)
	if err != nil {
		return false
	}
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || !verifiedChat(resp.Header, b, digest) {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20+1))
	var list struct {
		Data []json.RawMessage `json:"data"`
	}
	if err != nil || len(body) > 1<<20 || !wireJSON(body, false) || json.Unmarshal(body, &list) != nil {
		return false
	}
	matches := 0
	for _, raw := range list.Data {
		var row struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &row) != nil {
			return false
		}
		if row.ID == b.Chat.ServedModel {
			if !b.matchesResponse(raw) {
				return false
			}
			matches++
		}
	}
	return matches == 1
}
