package compute

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/gateway"
	"infershift/internal/issuance"
	"infershift/internal/limits"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"infershift/internal/testutil"
	survey "infershift/internal/topology"
)

// A response disappears after the last ingress has durably renewed its lease.
type lostRegionalAck struct {
	gateway.Remote
	lost    *atomic.Bool
	ingress string
}

func (r lostRegionalAck) RenewBatch(ctx context.Context, leases []authority.Lease) ([]authority.Receipt, error) {
	rows, err := r.Remote.RenewBatch(ctx, leases)
	if err == nil && leases[0].Ingress == r.ingress {
		r.lost.Store(true)
		return nil, errors.New("lost renewal")
	}
	return rows, err
}

func seedScalePool(tx *store.Tx, d string, p planner.Pool, at int64) {
	id := p.ID
	c := fleet.Cluster{Config: fleet.Config{ID: id, Pool: id, Source: "agent", Region: "region"}, State: "ACTIVE", Generation: 2, History: []fleet.Sample{{At: at, Healthy: true, GPUs: 1}}}
	intent := Intent{Spec: Spec{ID: id, Cluster: id, Version: "v1", Model: p.Model, Stage: "unified", Parallel: 1, Replicas: 1, SKU: "A100"}, Pool: id, Generation: 1, Artifact: Artifact{Engine: "vllm"}}
	r := Release{Intent: intent, Version: 2, Weight: 100, Reserved: 1, State: "READY", HealthySince: at, Observed: Readback{ID: id, Digest: intent.Digest(), Generation: 1, Actual: 1, Ready: 1, Measured: true, Warm: true}}
	snap := Snapshot{Cluster: id, Generation: 2, At: at, DeviceUntil: at + 45, GPUs: 1, Source: "agent", Releases: []Release{r}, Hardware: []Hardware{{SKU: "A100", GPUs: 1, Reserved: 1, MemoryMiB: 80000, Bins: []int64{1}}}}
	tx.Put("fleet/"+d+id, c)
	tx.Put("binding/"+d+id, fleet.Binding{ID: id, Enabled: true, Seen: at})
	tx.Put("compute/cluster/"+d+id, snap)
}

func parallelScale[T any](t *testing.T, rows []T, fn func(T) error) {
	t.Helper()
	if err := runScale(rows, 32, fn); err != nil {
		t.Fatal(err)
	}
}

func runScale[T any](rows []T, width int, fn func(T) error) error {
	slots := make(chan struct{}, width)
	var wg sync.WaitGroup
	errs := make(chan error, len(rows))
	for _, row := range rows {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := fn(row); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	return <-errs
}

func TestAtomicDelivery2000(t *testing.T) { runAtomicDelivery(t, false, false) }
func TestAtomicDelivery4096(t *testing.T) { runAtomicDelivery(t, true, false) }

// Monitor uses whole Unix seconds. A queued ticker event can land in
// the same second as the previous call and request an identical expiry.
func nextRenewalDelay(now time.Time, until int64) time.Duration {
	return max(0, time.Unix(until-authority.LeaseSec+1, 0).Sub(now))
}

func TestRenewalScheduleUsesNextLeaseSecond(t *testing.T) {
	until := int64(100) + authority.LeaseSec
	for _, tc := range []struct {
		now   time.Time
		delay time.Duration
	}{
		{time.Unix(100, 0), time.Second},
		{time.Unix(100, 999999999), time.Nanosecond},
		{time.Unix(101, 0), 0},
		{time.Unix(until, 0), 0},
	} {
		if got := nextRenewalDelay(tc.now, until); got != tc.delay {
			t.Fatalf("at %v got %v, want %v", tc.now, got, tc.delay)
		}
	}
}

// This shorter, separate probe lets the daily soak exercise the full
// signed route set without skipping any part of the scale acceptance test.
func TestRenewalProbe4096(t *testing.T) {
	if os.Getenv("INFERSHIFT_RENEWAL_PROBE") != "1" {
		t.Skip("daily renewal probe")
	}
	runAtomicDelivery(t, true, true)
}

// Keep the Go scheduler busy with concurrent snapshot hashing. Bound the
// contention to this test process and join every worker before fault injection.
func contend(t *testing.T, limits []model.Limit) func() {
	if os.Getenv("INFERSHIFT_RENEWAL_STRESS") != "1" {
		return func() {}
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	var batches atomic.Uint64
	n := min(2, runtime.GOMAXPROCS(0))
	for range n {
		wg.Go(func() {
			for ctx.Err() == nil {
				for part := range slices.Chunk(limits, 64) {
					if ctx.Err() != nil {
						return
					}
					_ = model.Hash(part)
					batches.Add(1)
					runtime.Gosched()
				}
			}
		})
	}
	t.Log("contention start", time.Now().Format(time.RFC3339Nano), "GOMAXPROCS", runtime.GOMAXPROCS(0), "workers", n)
	stop := sync.OnceFunc(func() {
		cancel()
		wg.Wait()
		t.Log("contention end", time.Now().Format(time.RFC3339Nano), "hash batches", batches.Load())
		if batches.Load() == 0 {
			t.Error("no competing work")
		}
	})
	t.Cleanup(stop)
	return stop
}

func runAtomicDelivery(t *testing.T, boundary, probe bool) {
	bin := os.Getenv("ETCD_BIN")
	if bin == "" || os.Getenv("INFERSHIFT_LARGE_TEST") != "1" {
		t.Skip("set ETCD_BIN and INFERSHIFT_LARGE_TEST=1 for live scale validation")
	}
	db := testutil.LocalEtcd(t, bin)("authority")
	regions := testutil.LocalEtcd(t, bin)
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	must(err)
	newService := func() *control.Service {
		return &control.Service{DB: db, Now: time.Now, Guarded: true, StrictObservations: true, Trust: 1, Issuer: "issuer", KeyID: "active", ValidateTargets: ValidateTargets}
	}
	svc := newService()
	build := testutil.ScaleBundle
	routes, ingresses, quota := 2000, 100, int64(126000)
	if boundary {
		build = testutil.BoundaryBundle
		routes, ingresses, quota = 4096, 16, 4096
	}
	last := fmt.Sprintf("gw-%03d", ingresses-1)
	b, e := build(t, time.Now().Unix())
	b.Policy.AllowStatic = false
	e = testutil.Bind(b, e)
	domain := b.Tenant + "/" + b.Scope + "/"
	actor := func(role string) control.Identity {
		return control.Identity{Tenant: b.Tenant, Scope: b.Scope, Role: role, Subject: role}
	}
	_, err = control.Publish(ctx, db, b)
	must(err)
	gateways := map[string]*gateway.Gateway{}
	serve, client := testutil.LocalTLS(t)
	mount := func(mux *http.ServeMux, name string, hit *atomic.Bool) *gateway.Gateway {
		g := &gateway.Gateway{Enabled: true, DB: regions(name), Now: time.Now, Audience: name, Issuer: "issuer", Trust: 1, Keys: map[string]ed25519.PublicKey{"active": pub}, Routes: map[string]gateway.Route{}, RequireLease: true}
		handler := g.HandlerWithReader("spiffe://issuer", "spiffe://router", "spiffe://signer", "spiffe://reconciler")
		mux.Handle("/"+name+"/", http.StripPrefix("/"+name, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hit != nil {
				hit.Store(true)
			}
			handler.ServeHTTP(w, r)
		})))
		return g
	}
	mux := http.NewServeMux()
	remote := gateway.Remote{Client: client("issuer"), URLs: map[string]string{}}
	remote.Client.Transport.(*http.Transport).MaxIdleConnsPerHost = 20
	for _, pool := range b.Snapshot.Pools {
		name := pool.Ingress
		if gateways[name] == nil {
			gateways[name] = mount(mux, name, nil)
		}
		for _, class := range b.Policy.Classes {
			gateways[name].Routes[name+"/"+pool.ID+"/"+class.Name] = gateway.Route{Scope: b.Scope, Config: pool.Config, MaxRPS: 200, MaxInFlight: 1000, RequireProof: true}
		}
	}
	url := serve(mux)
	for name := range gateways {
		remote.URLs[name] = url + "/" + name
	}
	newWorker := func(dispatcher, signer *control.Service, endpoints gateway.Remote) control.Dispatcher {
		if os.Getenv("INFERSHIFT_REMOTE_SIGNER") != "1" {
			return control.Dispatcher{Service: dispatcher, Key: priv, Endpoint: endpoints}
		}
		reader := gateway.Remote{Client: client("signer"), URLs: endpoints.URLs}
		reader.Client.Transport.(*http.Transport).MaxIdleConnsPerHost = 20
		url := serve(issuance.Handler("spiffe://issuer", control.Dispatcher{Service: signer, Key: priv, Endpoint: reader}))
		return control.Dispatcher{Service: dispatcher, Endpoint: endpoints, Signer: issuance.Remote{Client: client("issuer"), Origin: url}, VerifyKey: pub}
	}
	worker := newWorker(svc, svc, remote)
	if worker.Signer != nil {
		t.Log("isolated mTLS issuer and independent gateway readback")
	}
	d := worker
	rolling := os.Getenv("INFERSHIFT_ROLL_RENEWAL") == "1"
	if rolling && (!boundary || worker.Signer == nil || probe || os.Getenv("INFERSHIFT_FULL_WINDOWS") != "1") {
		t.Fatal("rolling renewal requires 4096 routes, remote signing and full windows")
	}
	refresh := func() {
		at := time.Now().Unix()
		must(runScale(slices.Collect(slices.Chunk(b.Snapshot.Pools, 28)), 4, func(batch []planner.Pool) error {
			return store.Update(ctx, db, func(tx *store.Tx) error {
				for _, pool := range batch {
					seedScalePool(tx, domain, pool, at)
					row := survey.Reading{RequestID: model.NewID(), Cluster: pool.ID, Pool: pool.ID, Hardware: model.Hash(pool.ID), Config: pool.Config, Generation: 2, Sequence: at, Watermark: at, Resources: map[string]survey.Measurement{}}
					for _, k := range pool.Resources {
						row.Resources[k] = survey.Measurement{Capacity: b.Snapshot.Resources[k].Capacity}
					}
					tx.Put("survey/"+domain+pool.ID, row)
				}
				return nil
			})
		}))
	}
	refresh()
	preview, err := svc.Survey(ctx, actor("sre"), control.SurveyChange{RequestID: model.NewID(), Action: "PREVIEW", Snapshot: e.Snapshot})
	must(err)
	if len(preview.Sources) != 2000 {
		t.Fatal("partial survey")
	}
	_, err = svc.Survey(ctx, actor("approver"), control.SurveyChange{RequestID: model.NewID(), Action: "PUBLISH", Snapshot: e.Snapshot, Digest: preview.Digest})
	must(err)
	e.Snapshot = preview.Digest
	must(store.Update(ctx, db, func(tx *store.Tx) error { tx.Put("routing/policy/"+domain, map[string]int{"Version": 1}); return nil }))
	_, err = svc.Evaluate(ctx, actor("sre"), e)
	must(err)
	id, err := store.Get[string](ctx, db, "decisions/"+domain+e.RequestID)
	must(err)
	key := domain + id
	load := func(state string) control.Plan {
		t.Helper()
		p, err := svc.Decision(ctx, actor("sre"), e.RequestID)
		must(err)
		if p.State != state {
			audit, _ := db.Scan(ctx, "audit/"+key+"/", "", 100)
			var last store.Entry
			if len(audit) > 0 {
				last, _ = db.Get(ctx, audit[len(audit)-1])
			}
			t.Fatalf("expected %s, got %s, last audit %s", state, p.State, last.Value)
		}
		return p
	}
	start := time.Now()
	must(svc.Compute(ctx, key))
	p := load("PROPOSED")
	if len(p.Decision.Steps[0].Limits) != routes || len(p.Charges) != 8002 || len(gateways) != ingresses {
		t.Fatal("partial plan")
	}
	digest := model.Hash(p.Decision)
	t.Log("compute", time.Since(start))
	report := func(serving bool) {
		t.Helper()
		m := map[string]*control.PathReport{}
		for _, l := range p.Decision.Steps[0].Limits {
			name := l.Ingress
			if m[name] == nil {
				m[name] = &control.PathReport{Ingress: name, Plan: digest, Policy: 1, Serving: serving, At: time.Now().Unix(), Targets: map[string]map[string]int64{}}
			}
			m[name].Targets[l.Pool] = map[string]int64{l.Pool: 2}
			m[name].Routes = append(m[name].Routes, l.Route())
		}
		list := []control.PathReport{}
		for _, v := range m {
			if len(v.Routes) != routes/ingresses {
				t.Fatal("partial ingress", v.Ingress, len(v.Routes))
			}
			list = append(list, *v)
		}
		parallelScale(t, list, func(v control.PathReport) error { return svc.ReportPaths(ctx, actor("executor"), id, v) })
	}
	report(false)
	advance := func(role, action, state string) {
		t.Helper()
		start := time.Now()
		req := model.Transition{RequestID: model.NewID(), Action: action, Digest: digest, Evidence: p.Decision.Proof}
		op, err := svc.Transition(ctx, actor(role), id, p.Version, req)
		must(err)
		retry, err := svc.Transition(ctx, actor(role), id, p.Version, req)
		must(err)
		if op != retry {
			t.Fatal("non-idempotent", action)
		}
		p = load(state)
		t.Log(action, time.Since(start))
	}
	advance("approver", "APPROVE", "APPROVED")
	advance("executor", "RESERVE", "RESERVED")
	verifyLedger := func(held bool) {
		t.Helper()
		q, err := store.Get[limits.Quota](ctx, db, "used/"+domain)
		must(err)
		if held && q.RPS != quota || !held && (q.RPS != 0 || q.InFlight != 0) {
			t.Fatal(q)
		}
		rows, err := svc.FrozenBudgets(ctx, b)
		must(err)
		for k, amount := range p.Charges {
			if !held {
				amount = 0
			}
			if rows[k].Used != amount {
				t.Fatal("wrong reservation", k, amount, rows[k])
			}
		}
	}
	verifyLedger(true)
	report(false)
	advance("executor", "APPLY", "APPLYING")
	start = time.Now()
	must(d.Deliver(ctx, key))
	p = load("VERIFYING")
	t.Log("deliver", time.Since(start))
	report(true)
	view, err := svc.Execution(ctx, actor("auditor"), id)
	must(err)
	if len(view.Entries) != routes || view.PermitUntil <= time.Now().Unix() {
		t.Fatal("no complete readback")
	}
	for _, r := range view.Entries {
		if r.Status != "LEASED" {
			t.Fatal(r.Route, r.Status)
		}
	}
	t.Log("applied, observed, now, permit", p.Applied, view.ObservedAt, time.Now().Unix(), view.PermitUntil)
	front := actor("executor")
	front.Subject = "front"
	dist, err := svc.Upstream(ctx, front, "gw-000")
	must(err)
	if len(dist.Limits) != routes || dist.Group != view.Group {
		t.Fatal("partial projection")
	}
	stopLoad := contend(t, dist.Limits)
	var permit atomic.Pointer[authority.Permit]
	var renewals int
	var slowest time.Duration
	var durations []int64
	previous := view.PermitUntil
	renew := func() {
		t.Helper()
		delay := nextRenewalDelay(time.Now(), previous)
		if delay > time.Second {
			t.Fatal("unexpected future lease start", delay)
		}
		time.Sleep(delay)
		start := time.Now()
		watch, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
		defer cancel()
		err := d.Monitor(watch, key)
		elapsed := time.Since(start)
		if err != nil || elapsed >= 3500*time.Millisecond {
			t.Fatalf("renewal %d took %v: %v", renewals+1, elapsed, err)
		}
		slowest = max(slowest, elapsed)
		renewals++
		durations = append(durations, elapsed.Nanoseconds())
		current, err := store.Get[authority.Permit](ctx, db, "atomic-live/"+key)
		if errors.Is(err, store.Missing) {
			load("VERIFYING")
		}
		must(err)
		now := time.Now().Unix()
		if current.Group != dist.Group || !current.Verify(pub) || now >= previous || current.Until <= previous {
			t.Fatalf("permit continuity lost at renewal %d: previous=%d now=%d current=%d", renewals, previous, now, current.Until)
		}
		previous = current.Until
		permit.Store(&current)
		t.Log("renewed", renewals, elapsed, "remaining sec", previous-now, "at", time.Now().Format(time.RFC3339Nano))
	}
	renew()
	p = load("VERIFYING")
	if probe {
		for range 2 {
			time.Sleep(1150 * time.Millisecond)
			report(true)
			renew()
		}
		stopLoad()
		t.Log("renewal-4096-ns", durations[0], durations[1], durations[2])
		return
	}
	lastRefresh := b.Snapshot.AsOf
	// Production admissions are not the watch worker. Run START and FINISH
	// concurrently with lease renewal, always reading the latest publication.
	admitCtx, cancelAdmissions := context.WithCancel(ctx)
	finished := make(chan struct{})
	var admissionErr error
	go func() {
		defer close(finished)
		admissionErr = runScale(dist.Limits, 32, func(l model.Limit) error {
			if err := admitCtx.Err(); err != nil {
				return err
			}
			g := gateways[l.Ingress]
			event := gateway.Event{Pool: l.Pool, Class: l.Class, Plan: digest, RequestID: model.NewID(), Action: "START", Permit: permit.Load()}
			if err := g.Handle(admitCtx, event); err != nil {
				return err
			}
			event.Action = "FINISH"
			event.Permit = nil
			return g.Handle(admitCtx, event)
		})
	}()
	defer func() { cancelAdmissions(); <-finished }()
	watchTick := time.NewTicker(time.Second)
	defer watchTick.Stop()
admissions:
	for {
		select {
		case <-finished:
			must(admissionErr)
			watchTick.Stop()
			break admissions
		case <-watchTick.C:
			if time.Now().Unix()-lastRefresh >= 20 {
				refresh()
				lastRefresh = time.Now().Unix()
			}
			report(true)
			renew()
		}
	}
	// After concurrent admissions have joined, rotate a quarter of the
	// gateways per renewal. Only immutable route config, keys and persistent
	// stores carry over. Old endpoints remain available for draining but are
	// absent from both the dispatcher's and the signer's new address books.
	rotated := 0
	rotate := func() func() {
		mux := http.NewServeMux()
		urls := maps.Clone(remote.URLs)
		first := rotated
		var hits [4]atomic.Bool
		for i := range hits {
			name := fmt.Sprintf("gw-%03d", first+i)
			next := mount(mux, name, &hits[i])
			next.Routes = maps.Clone(gateways[name].Routes)
			gateways[name] = next
		}
		base := serve(mux)
		for i := range hits {
			name := fmt.Sprintf("gw-%03d", first+i)
			urls[name] = base + "/" + name
		}
		remote = gateway.Remote{Client: client("issuer"), URLs: urls}
		remote.Client.Transport.(*http.Transport).MaxIdleConnsPerHost = 20
		d = newWorker(newService(), newService(), remote)
		return func() {
			for i := range hits {
				if !hits[i].Load() {
					t.Fatalf("replacement gateway %d never served", first+i)
				}
			}
			rotated += len(hits)
			t.Log("rotated", rotated, "gateways, new signer and dispatcher, renewal", renewals)
		}
	}
	if os.Getenv("INFERSHIFT_FULL_WINDOWS") == "1" {
		for window := 1; window <= int(planner.RequiredWindows); window++ {
			req, err := svc.Requirements(ctx, actor("observer"), id)
			must(err)
			if len(req.Groups) != routes+len(b.Policy.Classes) {
				t.Fatal("missing observation groups")
			}
			for {
				if time.Now().Unix()-lastRefresh >= 20 {
					refresh()
					lastRefresh = time.Now().Unix()
				}
				report(true)
				if rolling && rotated < ingresses {
					check := rotate()
					renew()
					check()
				} else {
					renew()
				}
				if time.Now().Unix() >= req.NextEnd {
					break
				}
				time.Sleep(1150 * time.Millisecond)
			}
			w := control.Window{End: req.NextEnd, Watermark: req.NextEnd, Mature: true, Healthy: true, Digest: req.Digest, RequestID: model.NewID(), SourceDigest: model.Hash(req), TTFT: 1, TPOT: 1}
			for i, route := range req.Groups {
				w.Groups = append(w.Groups, control.Group{Route: route, Samples: 1, Delivered: 1, Joint: 1, TTFT: 1, TPOT: 1})
				w.Samples++
				w.Delivered++
				for source := range 3 {
					w.Streams = append(w.Streams, control.StreamRange{Source: fmt.Sprintf("source-%04d-%d", i, source), Boot: "run", First: int64(window), Last: int64(window)})
				}
			}
			op, err := svc.Observe(ctx, actor("observer"), id, w)
			must(err)
			t.Log("window", window, "groups", len(w.Groups), "streams", len(w.Streams), op.State, "renewals", renewals, "slowest", slowest)
		}
		if rolling && rotated != ingresses {
			t.Fatal("incomplete rotation")
		}
		p = load("COMMITTED")
		ready, err := svc.Readiness(ctx, actor("sre"), "")
		must(err)
		if len(ready.Plans) != 1 || ready.Plans[0].Covered != routes {
			t.Fatal("partial readiness")
		}
	}
	stopLoad()
	report(true)
	lost := &atomic.Bool{}
	d.Endpoint = lostRegionalAck{remote, lost, last}
	must(d.Monitor(ctx, key))
	if !lost.Load() {
		t.Fatal("renewal failed before injected ack loss")
	}
	p = load("HOLD")
	if _, err := svc.Upstream(ctx, front, last); err == nil {
		t.Fatal("held projection")
	}
	verifyLedger(true)
	d.Endpoint = remote
	advance("executor", "COMPENSATE", "COMPENSATING")
	must(d.Deliver(ctx, key))
	verifyLedger(true)
	time.Sleep(2 * time.Second)
	drain := func(c authority.Payload) error {
		return gateways[c.Audience].Reconcile(ctx, gateway.DrainProof{Route: c.Limits[0].Route(), Plan: c.Plan, GrantID: c.ID, Watermark: time.Now().Unix(), SourceDigest: model.Hash(c)})
	}
	parallelScale(t, p.Commands[:routes-1], drain)
	must(d.Deliver(ctx, key))
	verifyLedger(true)
	must(drain(p.Commands[routes-1]))
	must(d.Deliver(ctx, key))
	p = load("REVOKED")
	verifyLedger(false)
	t.Logf("%d readbacks and admissions, lost ack, %d/%d held, %d/%d refunded", routes, routes-1, routes, routes, routes)
	completedID := p.ID
	// A new plan over all released routes loses a lease acknowledgement
	// before its first publication. No subset may activate, even in the
	// regional database that accepted the final lease.
	refresh()
	e.RequestID = model.NewID()
	_, err = svc.Evaluate(ctx, actor("sre"), e)
	must(err)
	id, err = store.Get[string](ctx, db, "decisions/"+domain+e.RequestID)
	must(err)
	key = domain + id
	must(svc.Compute(ctx, key))
	p = load("PROPOSED")
	digest = model.Hash(p.Decision)
	report(false)
	advance("approver", "APPROVE", "APPROVED")
	advance("executor", "RESERVE", "RESERVED")
	advance("executor", "APPLY", "APPLYING")
	lost.Store(false)
	d.Endpoint = lostRegionalAck{remote, lost, last}
	must(d.Deliver(ctx, key))
	if !lost.Load() {
		t.Fatal("never reached last ingress")
	}
	p = load("HOLD")
	verifyLedger(true)
	for _, prefix := range []string{"activation/", "atomic-live/", "regional-group/"} {
		row, err := db.Get(ctx, prefix+key)
		must(err)
		if row.Revision != 0 {
			t.Fatal("partial publication", prefix)
		}
	}
	parallelScale(t, p.Decision.Steps[0].Limits, func(l model.Limit) error {
		event := gateway.Event{Pool: l.Pool, Class: l.Class, Plan: digest, RequestID: model.NewID(), Action: "START"}
		var fault *model.Fault
		if err := gateways[l.Ingress].Handle(ctx, event); !errors.As(err, &fault) || fault.Code != "inactive-grant" {
			return fmt.Errorf("route %s was not fenced: %v", l.Route(), err)
		}
		return nil
	})
	d = worker
	advance("executor", "COMPENSATE", "COMPENSATING")
	must(d.Deliver(ctx, key))
	time.Sleep(2 * time.Second)
	parallelScale(t, p.Commands, drain)
	must(d.Deliver(ctx, key))
	p = load("REVOKED")
	verifyLedger(false)
	t.Logf("initial lost ack, 0/%d admitted, replacement dispatcher recovered all budgets", routes)
	if os.Getenv("INFERSHIFT_SCALE_BROWSER") == "1" {
		verifyScaleConsole(t, svc, actor("auditor"), completedID, routes, ingresses)
	}
}
