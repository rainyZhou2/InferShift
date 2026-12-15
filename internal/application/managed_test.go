package application_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/edge"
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
	"sync/atomic"
	"testing"
	"time"
)

type localHTTP func(*http.Request) (*http.Response, error)

func (f localHTTP) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFollowRealInventoryUntilFirstResponse(t *testing.T) {
	exerciseInventory(t, false, [2]http.Handler{http.HandlerFunc(inventoryEngine)})
}
func TestAtomicManagedDelivery(t *testing.T) {
	local := http.HandlerFunc(inventoryEngine)
	exerciseManagedFollow(t, [2]http.Handler{local, local})
	t.Log("managed-follow-completions 3")
}

func inventoryEngine(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		w.Header().Set("X-InferShift-Warm", "ready")
		w.Header().Set("X-Model-Version", "v1")
		w.Header().Set("X-Deployment-Revision", "2")
		w.WriteHeader(200)
		return
	}
	var request routing.Completion
	if r.URL.Path != "/v1/completions" || json.NewDecoder(r.Body).Decode(&request) != nil || len(request.Prompt) != 1 || request.MaxTokens != 2 {
		w.WriteHeader(400)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	io.WriteString(w, `{"choices":[{"text":"ok","finish_reason":"stop"}]}`)
}

func exerciseManagedFollow(t *testing.T, engines [2]http.Handler) {
	if engines[0] == nil || engines[1] == nil {
		t.Fatal("both inference endpoints are required")
	}
	exerciseInventory(t, true, engines)
}

func exerciseInventory(t *testing.T, grouped bool, engines [2]http.Handler) {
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
	var nanos atomic.Int64
	nanos.Store(time.Now().UnixNano())
	s.Now = func() time.Time { return time.Unix(0, nanos.Load()) }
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
	uri, _ := url.Parse("spiffe://anchor")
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
	var calls atomic.Int64
	var outage atomic.Bool
	backend := access("engine").Transport
	digest := model.Hash(p.Decision)
	for _, l := range p.Decision.Steps[0].Limits {
		provider := engines[0]
		if l.Ingress == "gw-c" {
			provider = engines[1]
		}
		engine := serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS.VerifiedChains[0][0].URIs[0].String() != "spiffe://engine" {
				w.WriteHeader(403)
				return
			}
			if r.URL.Path == "/health" {
				if l.Ingress == "gw-b" && outage.Load() {
					w.WriteHeader(503)
					return
				}
			} else {
				if r.Header.Get("X-InferShift-Plan") != digest || r.Header.Get("X-InferShift-Route") != l.Route() || r.Header.Get("X-Request-ID") == "" {
					w.WriteHeader(412)
					return
				}
				calls.Add(1)
			}
			provider.ServeHTTP(w, r)
		}))
		gw := &gateway.Gateway{RequireLease: grouped, DB: &testutil.Memory{}, Trust: 1, Now: s.Now, Enabled: true, Keys: map[string]ed25519.PublicKey{"active": pub}, Issuer: "lab", Audience: l.Ingress, Routes: map[string]gateway.Route{l.Route(): {RequireProof: true, Scope: b.Scope, Config: p.Config[l.Route()], MaxRPS: 200, MaxInFlight: 2000}}}

		cfg := routing.Regional{Domain: domain, PlanID: "follow", Ingress: l.Ingress, OperatorURI: "spiffe://site/admin", Slots: 4, Queue: 8, Clients: map[string]routing.Client{uri.String(): {Class: l.Class, Model: "chat", Version: "v1", Mode: "unified", Origin: "shanghai-01"}}, Backends: map[string]routing.Backend{}}
		if grouped {
			cfg.ReadinessTimeoutMS = 1000
		}
		targets, err := compute.LivePools(ctx, s, domain, []string{l.Pool})
		must(err)
		for _, n := range targets {
			if n.Stage == "unified" {
				cfg.Backends[n.ID] = routing.Backend{URL: engine, Cluster: n.Cluster, Engine: n.Engine, Model: n.Model, Version: n.Version, Stage: n.Stage, Pool: n.Pool, Revision: n.Revision, Config: p.Config[l.Route()]}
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
			nanos.Add(int64(time.Second))
			sites, err := s.Fleet().List(ctx, domain)
			must(err)
			for _, site := range sites {
				if site.Pool != l.Pool {
					continue
				}
				sample := site.Latest()
				sample.At = s.Now().Unix()
				sample.TTFT = 500
				_, err = s.Fleet().Report(ctx, fleet.Actor{Domain: domain, Subject: site.Source, Role: "observer"}, fleet.Report{ID: site.ID, RequestID: model.NewID(), Version: site.Version, Sample: sample})
				must(err)
			}
		}
		must(remote.Refresh(ctx, plane))
		if plane.Ready(ctx) || calls.Load() != 0 {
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
		if w.Code != 200 || calls.Load() != int64(i+1) {
			t.Fatal(w.Code, calls.Load(), w.Body.String())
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
		sites := map[string]string{}
		for name, plane := range planes {
			sites[name] = serve(plane)
		}
		front, err := edge.New(edge.Config{Domain: domain, Class: "chat", Anchor: "gw-b", Control: "https://control.local", AuditURI: "spiffe://audit", Sites: sites, Slots: 4, Clients: map[string]edge.Package{"spiffe://subscriber": {ID: "trial", RPS: 50, Daily: 100}}}, &testutil.Memory{}, access("anchor").Transport, s.Now)
		must(err)
		must(front.Install(projection))
		endpoint, subscriber := serve(front), access("subscriber")
		send := func(id string) int {
			t.Helper()
			data := model.Canonical(routing.Completion{Model: "chat", Prompt: []int64{1}, MaxTokens: 2})
			req, err := http.NewRequestWithContext(ctx, "POST", endpoint+"/v1/completions", bytes.NewReader(data))
			must(err)
			req.Header.Set("Idempotency-Key", id)
			req.Header.Set("Content-Type", "application/json")
			resp, err := subscriber.Do(req)
			must(err)
			defer resp.Body.Close()
			raw, err := io.ReadAll(resp.Body)
			must(err)
			t.Log(id, resp.StatusCode, len(raw))
			return resp.StatusCode
		}
		nanos.Add(int64(time.Second))
		// These keys fall on opposite sides of the fixture's weighted split.
		if send("client-0") != 200 || send("client-0") != 202 || send("client-6") != 200 || calls.Load() != 4 {
			t.Fatal("duplicate or missing completion", calls.Load())
		}
		for _, l := range projection.Limits {
			row, err := grants.Read(ctx, l)
			must(err)
			if row.Completed != 2 || row.Active != 0 {
				t.Fatal("missing regional closure", row)
			}
		}
		group, initialDeadline := projection.Group, projection.Until
		for elapsed := 2; elapsed <= 34; elapsed += 2 {
			nanos.Add(int64(2 * time.Second))
			outage.Store(elapsed <= 4)
			for _, plane := range planes {
				must(remote.Refresh(ctx, plane))
			}
			must(dispatcher.Monitor(ctx, domain+plan))
			projection, err = s.Upstream(ctx, a, "gw-b")
			must(err)
			recovered := elapsed == 34
			if projection.Group != group || !planes["gw-c"].Ready(ctx) || planes["gw-b"].Ready(ctx) != recovered ||
				recovered && len(projection.Unavailable) > 0 || !recovered && (len(projection.Unavailable) != 1 || projection.Unavailable[0] != "gw-b/chat-b/chat") {
				t.Fatal("incorrect group or readiness", elapsed, projection)
			}
			must(front.Install(projection))
			switch elapsed {
			case 2:
				if send("outage") != 200 || send("outage") != 202 {
					t.Fatal("failed over more than once")
				}
			case 14:
				if s.Now().Unix() <= initialDeadline || send("renewed") != 200 {
					t.Fatal("failed to renew surviving route")
				}
			case 34:
				if send("recovered-1") != 200 {
					t.Fatal("failed to recover after cooldown")
				}
			}
		}
		for _, l := range projection.Limits {
			row, err := grants.Read(ctx, l)
			must(err)
			t.Log(l.Route(), row.Accepted, row.Completed, row.Active)
			if row.Active != 0 || row.Accepted != row.Completed || l.Ingress == "gw-b" && row.Completed != 3 || l.Ingress == "gw-c" && row.Completed != 4 {
				t.Fatal("misdirected or unclosed execution", row)
			}
		}
		change := func(action string) {
			t.Helper()
			p = read()
			_, err := s.Transition(ctx, actor("sre"), plan, p.Version, model.Transition{RequestID: model.NewID(), Action: action, Evidence: p.Decision.Proof, Digest: model.Hash(p.Decision)})
			must(err)
			must(dispatcher.Deliver(ctx, domain+plan))
			p = read()
		}
		change("HOLD")
		nanos.Add(int64(time.Second))
		if _, err := s.Upstream(ctx, a, "gw-b"); err == nil || !p.Reserved || s.Now().Unix()+1 >= projection.Until || send("after-stop") < 400 || calls.Load() != 7 {
			t.Fatal("stale projection bypassed stop", p.State)
		}
		change("COMPENSATE")
		nanos.Add(int64(2 * time.Second))
		reconciler := access("reconciler")
		for i, cmd := range p.Commands {
			before := read()
			if !before.Reserved || before.State != "COMPENSATING" {
				t.Fatal("partial drain released budget", i, before.State)
			}
			proof := gateway.DrainProof{Route: cmd.Limits[0].Route(), Plan: cmd.Plan, GrantID: cmd.ID, Watermark: s.Now().Unix(), SourceDigest: model.Hash(cmd)}
			resp, err := reconciler.Post(grants.URLs[cmd.Audience]+"/internal/drain", "application/json", bytes.NewReader(model.Canonical(proof)))
			must(err)
			resp.Body.Close()
			if resp.StatusCode != 204 {
				t.Fatal("drain", resp.StatusCode)
			}
			must(dispatcher.Deliver(ctx, domain+plan))
		}
		if end := read(); end.Reserved || end.State != "REVOKED" {
			t.Fatal("reservation retained after drain", end.State)
		}
	}
}
