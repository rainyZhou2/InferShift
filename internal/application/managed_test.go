package application_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/gateway"
	"infershift/internal/lab"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/routing"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

type localHTTP func(*http.Request) (*http.Response, error)

func (f localHTTP) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFollowRealInventoryUntilFirstResponse(t *testing.T) { exerciseInventory(t, false) }
func TestAtomicManagedDelivery(t *testing.T)                 { exerciseInventory(t, true) }
func exerciseInventory(t *testing.T, grouped bool) {
	t.Chdir("../..")
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	s, err := lab.Seed(ctx)
	must(err)
	clock := time.Now()
	s.Now = func() time.Time { return clock }
	s.Guarded = true
	s.ValidateTargets = compute.ValidateTargets
	s.Trust = 1
	s.KeyID = "active"
	s.Issuer = "lab"
	must(lab.SeedCompute(ctx, s))
	must(lab.SeedRouting(ctx, s))
	actor := func(role string) control.Identity {
		return control.Identity{Tenant: "team", Scope: "chat-prod", Role: role, Subject: role}
	}
	domain := platform.Domain(actor("sre"))
	_, b, err := s.Current(ctx, actor("sre"))
	must(err)
	b.Policy.Guarded = true
	if grouped {
		b.Policy.AllowStatic = true
		b.Policy.Upstream = "front"
		s.StrictObservations = true
	}
	b.Policy.Revision++
	b.Snapshot.Revision++
	b.Policy.Observer = "observer"
	b.Policy.Regional = map[string]string{"gw-b": "executor", "gw-c": "executor"}
	b.Policy.Classes[0].Models = []string{"chat"}
	b.Policy.Classes[0].Zones = []string{"cn-east", "ap-south"}
	for i, z := range b.Policy.Classes[0].Zones {
		b.Snapshot.Pools[i].Model = "chat"
		b.Snapshot.Pools[i].Zone = z
	}
	m, err := control.Publish(ctx, s.DB, b)
	must(err)
	e := model.Evaluation{RequestID: "trial", Scope: b.Scope, Snapshot: m.Snapshot, Policy: m.Policy, Calibration: m.Calibration, Mode: "Guarded", Demand: 100, Horizon: 300, Failed: []string{"idc-a", "power-c"}}
	expected := 1
	if grouped {
		e.Failed = []string{"idc-a"}
		e.AtomicShards = true
		expected = 2
	}
	_, err = s.Evaluate(ctx, actor("sre"), e)
	must(err)
	plan, err := store.Get[string](ctx, s.DB, "decisions/"+domain+e.RequestID)
	must(err)
	must(s.Compute(ctx, domain+plan))
	read := func() control.Plan { p, err := s.Decision(ctx, actor("sre"), "trial"); must(err); return p }
	p := read()
	if p.State != "PROPOSED" || len(p.Decision.Steps[0].Limits) != expected {
		t.Fatal(p.Decision)
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(err)
	uri, _ := url.Parse("spiffe://site/client")
	serve, access := testutil.LocalTLS(t)
	grants := gateway.Remote{Client: access("issuer"), URLs: map[string]string{}}
	planes := map[string]*routing.Plane{}
	mux := http.NewServeMux()
	routing.Register(mux, s, compute.Live, compute.LivePools)
	remote := routing.Remote{Control: "https://control.local", Token: func() (string, error) { return "observer-token", nil }, Transport: localHTTP(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(r, actor("executor"), false))
		if w.Code >= 400 {
			t.Log(r.URL, w.Code, w.Body.String())
		}
		return w.Result(), nil
	})}
	calls := 0
	backend := localHTTP(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/health" {
			calls++
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`))}, nil
	})
	for _, l := range p.Decision.Steps[0].Limits {
		gw := &gateway.Gateway{RequireLease: grouped, DB: &testutil.Memory{}, Trust: 1, Now: s.Now, Enabled: true, Keys: map[string]ed25519.PublicKey{"active": pub}, Issuer: "lab", Audience: l.Ingress, Routes: map[string]gateway.Route{l.Route(): {RequireProof: true, Scope: b.Scope, Config: p.Config[l.Route()], MaxRPS: 200, MaxInFlight: 2000}}}

		cfg := routing.Regional{Domain: domain, PlanID: "follow", Ingress: l.Ingress, OperatorURI: "spiffe://site/admin", Slots: 4, Queue: 8, Clients: map[string]routing.Client{uri.String(): {Class: l.Class, Model: "chat", Version: "v1", Mode: "unified", Origin: "shanghai-01"}}, Backends: map[string]routing.Backend{}}
		targets, err := compute.LivePools(ctx, s, domain, []string{l.Pool})
		must(err)
		for _, n := range targets {
			if n.Stage == "unified" {
				cfg.Backends[n.ID] = routing.Backend{URL: "https://site.local", Cluster: n.Cluster, Engine: n.Engine, Model: n.Model, Version: n.Version, Stage: n.Stage, Pool: n.Pool, Revision: n.Revision, Config: p.Config[l.Route()]}
			}
		}

		grants.URLs[l.Ingress] = serve(gw.Handler("spiffe://issuer", "spiffe://router", "spiffe://reconciler"))
		gate := routing.Remote{Gateway: grants.URLs[l.Ingress], Transport: access("router").Transport}
		plane, err := routing.NewPlane(cfg, &testutil.Memory{}, gate, backend, s.Now)
		planes[l.Ingress] = plane
		must(err)
		if grouped && l.Ingress == "gw-c" {
			// The Singapore fixture has an active TTFT incident. Require fresh healthy
			// evidence before this shard can attest and the whole plan can proceed.
			if err := remote.Refresh(ctx, plane); err == nil || plane.Ready(ctx) {
				t.Fatal("degraded route attested")
			}
			if _, err := s.Transition(ctx, actor("approver"), plan, p.Version, model.Transition{RequestID: model.NewID(), Action: "APPROVE", Evidence: p.Decision.Proof, Digest: model.Hash(p.Decision)}); err == nil {
				t.Fatal("missing path approved")
			}
			clock = clock.Add(time.Second)
			sites, err := s.Fleet().List(ctx, domain)
			must(err)
			for _, site := range sites {
				if site.Pool != l.Pool {
					continue
				}
				sample := site.Latest()
				sample.At = clock.Unix()
				sample.TTFT = 500
				_, err = s.Fleet().Report(ctx, fleet.Actor{Domain: domain, Subject: site.Source, Role: "observer"}, fleet.Report{ID: site.ID, RequestID: model.NewID(), Version: site.Version, Sample: sample})
				must(err)
			}
		}
		must(remote.Refresh(ctx, plane))
		if plane.Ready(ctx) || calls != 0 {
			t.Fatal("preflight admitted traffic")
		}
	}
	for _, action := range []string{"APPROVE", "RESERVE", "APPLY"} {
		subject := "executor"
		if action == "APPROVE" {
			subject = "approver"
		}
		_, err = s.Transition(ctx, actor(subject), plan, p.Version, model.Transition{RequestID: model.NewID(), Action: action, Evidence: p.Decision.Proof, Digest: model.Hash(p.Decision)})
		must(err)
		p = read()
	}
	dispatcher := control.Dispatcher{Service: s, Key: key, Endpoint: grants}
	must(dispatcher.Deliver(ctx, domain+plan))
	if read().State != "VERIFYING" {
		t.Fatal(read().State)
	}
	for i, l := range p.Decision.Steps[0].Limits {
		plane := planes[l.Ingress]
		must(remote.Refresh(ctx, plane))
		if !plane.Ready(ctx) {
			t.Fatal("missing live route")
		}
		req := httptest.NewRequest("POST", "/v1/completions", bytes.NewReader(model.Canonical(routing.Completion{Model: "chat", Prompt: []int64{1}, MaxTokens: 2})))
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{uri}}}}}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "request")
		w := httptest.NewRecorder()
		plane.ServeHTTP(w, req)
		if w.Code != 200 || calls != i+1 {
			t.Fatal(w.Code, calls, w.Body.String())
		}
		receipt, err := grants.Read(ctx, l)
		must(err)
		if receipt.Active != 0 || receipt.Completed != 1 {
			t.Fatal("unreleased")
		}
	}
	if grouped {
		a := actor("executor")
		a.Subject = "front"
		projection, err := s.Upstream(ctx, a, "gw-b")
		must(err)
		if len(projection.Limits) != 2 || projection.Until <= s.Now().Unix() {
			t.Fatal("missing authorized projection")
		}
	}
}
