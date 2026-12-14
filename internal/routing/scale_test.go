package routing

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestLargeAtomicRegionalAdmission(t *testing.T) {
	p, g, s, key := leasedRegional(t, func(*http.Request) (*http.Response, error) {
		return response(`{"model":"chat","choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
	}, true)
	s.Policy.Version++
	var grants []authority.Grant
	var leases []authority.Lease
	for i := 2; i < 2000; i++ {
		name := fmt.Sprintf("cluster-%04d", i)
		site := s.Policy.Sites[0]
		site.Cluster = name
		s.Policy.Sites = append(s.Policy.Sites, site)
		if i >= 256 {
			continue
		}
		n, b, ep := s.Nodes[0], s.Bindings[0], p.cfg.Backends[s.Nodes[0].ID]
		n.ID, n.Pool, n.Cluster = name, name, name
		ep.Pool, ep.Cluster, ep.URL = name, name, "https://"+name+".test"
		p.cfg.Backends[name] = ep
		b.Limit.Pool = name
		s.Nodes = append(s.Nodes, n)
		s.Bindings = append(s.Bindings, b)
		l := b.Limit
		g.Routes[l.Route()] = g.Routes[s.Bindings[0].Limit.Route()]
		payload := authority.Payload{Atomic: s.Permit.Atomic, LeaseUntil: 108, RequireProof: true, ID: name, Scope: "chat", Issuer: g.Issuer, Audience: g.Audience,
			Trust: g.Trust, Epoch: 1, Seq: 1, Plan: s.Plan, Resources: s.Permit.Resources, Commit: model.Hash("commit"), Config: b.Config,
			From: "1970-01-01T00:01:35Z", Until: "1970-01-01T00:02:20Z", Limits: []model.Limit{l}, KeyID: "signer"}
		grant := payload.Sign(key)
		grants = append(grants, grant)
		leases = append(leases, authority.Lease{Ingress: g.Audience, Route: l.Route(), Group: s.Permit.Group, Digest: model.Hash(grant), Until: 108})
	}
	ctx := t.Context()
	for batch := range slices.Chunk(grants, 32) {
		if _, err := g.InstallBatch(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	for batch := range slices.Chunk(leases, 32) {
		if _, err := g.RenewBatch(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Apply(ctx, s); err != nil {
		t.Fatal(err)
	}
	v, err := p.preflight(&s)
	if err != nil || len(v.Routes) != 256 || len(v.Targets) != 256 || v.Routes[255] != "local/cluster-0255/interactive" {
		t.Fatal("incomplete paths", len(v.Routes), len(v.Targets), err)
	}
	if w := infer(p, "live"); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	unsafe := s
	unsafe.Permit = nil
	if err := p.Apply(ctx, unsafe); err == nil {
		t.Fatal("large non-atomic snapshot accepted")
	}
	unsafe.Until = 0
	if _, err := p.preflight(&unsafe); err != nil {
		t.Fatal("preflight unavailable", err)
	}
	delete(p.cfg.Backends, "cluster-0255")
	if _, err := p.preflight(&s); err == nil {
		t.Fatal("partial projection accepted")
	}
}

func TestRegionalPreflightSchedulesSharedQueriesOnce(t *testing.T) {
	p, _, s := regionalFixture(t, roundTrip(nil), false)
	var scores int
	if err := p.scheduler.Register("counted", func(_ Path, _ Query, _ Policy) int64 { scores++; return 0 }); err != nil {
		t.Fatal(err)
	}
	s.Policy.Strategy = "counted"
	if report, err := p.preflight(&s); err != nil || len(report.Routes) != 2 || len(report.Targets) != 2 || scores != 2 {
		t.Fatal("shared candidate set rescored for every binding", scores, err)
	}
	s.Bindings = append(s.Bindings, s.Bindings[0])
	if _, err := p.preflight(&s); err == nil {
		t.Fatal("duplicate preflight route accepted")
	}
}

func TestCatalogLargeAtomicFollowIsScopedAndQuotaIsGlobal(t *testing.T) {
	ctx := t.Context()
	at := time.Unix(1800000000, 0)
	b, e := testutil.ScaleBundle(t, at.Unix())
	db := &testutil.Memory{}
	s := &control.Service{Guarded: true, StrictObservations: true, DB: db, Trust: 1, ValidateTargets: compute.ValidateTargets, Now: func() time.Time { return at }}
	domain := b.Tenant + "/" + b.Scope + "/"
	if _, err := control.Publish(ctx, db, b); err != nil {
		t.Fatal(err)
	}
	policy, _, _ := sampleSchedule()
	policy.Sites = nil
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		for _, p := range b.Snapshot.Pools {
			tx.Put("binding/"+domain+p.ID, fleet.Binding{ID: p.ID, Seen: at.Unix(), Enabled: true})
			policy.Sites = append(policy.Sites, Site{Cluster: p.ID, Zone: p.Zone, Cloud: "private", RTTms: 1, MicrosPerK: 1})
		}
		tx.Put("routing/policy/"+domain, policy)
		tx.Put("quota/"+domain, platform.Quota{RPS: 126000})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	a := control.Identity{Tenant: b.Tenant, Scope: b.Scope, Role: "sre", Subject: "operator"}
	if _, err := s.Evaluate(ctx, a, e); err != nil {
		t.Fatal(err)
	}
	id, err := store.Get[string](ctx, db, "decisions/"+domain+e.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Compute(ctx, domain+id); err != nil {
		t.Fatal(err)
	}
	c := Catalog{Service: s, Scheduler: NewScheduler(), Pools: func(ctx context.Context, _ *control.Service, d string, pools []string) ([]platform.Target, error) {
		if d != domain || len(pools) != 20 || !slices.Contains(pools, "pool-1980") || !slices.Contains(pools, "pool-1999") {
			t.Fatal("wrong subgraph", d, pools)
		}
		return []platform.Target{}, nil
	}}
	snap, err := c.project(ctx, domain, "follow", "gw-099", "executor")
	if err != nil || snap.PlanID != id || snap.Permit != nil || snap.Until != 0 || len(snap.Bindings) != 20 || len(snap.Policy.Sites) != 2000 {
		t.Fatal("missing dry projection", len(snap.Bindings), err)
	}
	for _, b := range snap.Bindings {
		if b.Limit.Ingress != "gw-099" || b.Limit.RPS != 50 || b.Limit.Retry != 13 {
			t.Fatal("foreign binding", b)
		}
	}
	if _, err := c.project(ctx, domain, id, "gw-099", "other"); err == nil {
		t.Fatal("wrong regional actor")
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error { tx.Put("quota/"+domain, platform.Quota{RPS: 125999}); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := c.project(ctx, domain, id, "gw-099", "executor"); err == nil {
		t.Fatal("whole-group quota lost during projection")
	}
}
