package compute

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

var op = control.Identity{Tenant: "t", Scope: "s", Role: "operator", Subject: "admin"}
var observer = control.Identity{Tenant: "t", Scope: "s", Role: "observer", Subject: "east-agent"}

const scope = "t/s/"

func code(t *testing.T, err error, want string) {
	t.Helper()
	var f *model.Fault
	if !errors.As(err, &f) || f.Code != want {
		t.Fatalf("want %q got %v", want, err)
	}
}
func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func header(version int64) Header { return Header{RequestID: model.NewID(), Version: version} }
func permit() Permit {
	return Permit{Header: header(0), UID: "kube-east", Config: fleet.Config{ID: "east", Name: "East", Source: observer.Subject, Region: "cn", Pool: "pool", Engine: "vllm"}, Rules: fleet.Thresholds{Util: 90, KV: 90, TTFT: 500, TPOT: 80}}
}
func service(now *int64) *control.Service {
	return &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(*now, 0) }}
}
func TestBoundEnrollment(t *testing.T) {
	ts := int64(100)
	s := service(&ts)
	ctx := t.Context()
	p := permit()
	_, err := Authorize(ctx, s, op, p)
	check(t, err)
	q := Enrollment{Header: header(0), Cluster: p.Config.ID, UID: p.UID}
	bad := observer
	bad.Subject = "west-agent"
	_, err = Enroll(ctx, s, bad, q)
	code(t, err, "wrong-observer")
	wrong := q
	wrong.UID = "kube-west"
	_, err = Enroll(ctx, s, observer, wrong)
	code(t, err, "wrong-observer")
	c, err := Enroll(ctx, s, observer, q)
	check(t, err)
	if c.State != "REGISTERED" {
		t.Fatal(c)
	}
	_, err = Enroll(ctx, s, observer, q)
	check(t, err)
	p.Header = header(0)
	p.Config.ID = "other"
	_, err = Authorize(ctx, s, op, p)
	code(t, err, "cluster-bound")
	m := http.NewServeMux()
	Register(m, s)
	r := platform.With(httptest.NewRequest("GET", "/v1/compute/agent/east", nil), bad, false)
	w := httptest.NewRecorder()
	m.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
	r = platform.With(httptest.NewRequest("POST", "/v1/compute/enroll", bytes.NewReader(model.Canonical(q))), observer, false)
	w = httptest.NewRecorder()
	m.ServeHTTP(w, r)
	if w.Code != 400 {
		t.Fatal(w.Code)
	}
}
func setup(t *testing.T) (*control.Service, *int64, Inventory) {
	t.Helper()
	ts := int64(100)
	s := service(&ts)
	ctx := t.Context()
	p := permit()
	_, err := Authorize(ctx, s, op, p)
	check(t, err)
	c, err := Enroll(ctx, s, observer, Enrollment{Header: header(0), Cluster: "east", UID: p.UID})
	check(t, err)
	_, err = s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: c.Version, Sample: fleet.Sample{At: ts, GPUs: 2, Healthy: true, Peers: []string{}}})
	check(t, err)
	_, err = s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: "ACTIVATE", Version: c.Version, Config: p.Config})
	check(t, err)
	plan, err := Work(ctx, s, observer, "east")
	check(t, err)
	d := Device{UUID: "GPU-1", SKU: "A100", NUMA: "0", MemoryMiB: 80000, UsedMiB: 120, NVLink: []string{"GPU-2"}, Healthy: true}
	d2 := d
	d2.UUID = "GPU-2"
	d2.NVLink = []string{"GPU-1"}
	r := Inventory{Header: header(plan.Generation), UID: p.UID, Cluster: "east", At: ts, Nodes: []Node{{Name: "host", UID: "node1", DevicesAt: ts, Ready: true, GPUs: 2, Devices: []Device{d, d2}}}, Readbacks: []Readback{}}
	_, err = Observe(ctx, s, observer, r)
	check(t, err)
	_, err = Publish(ctx, s, op, Publication{Header: header(0), Artifact: Artifact{Model: "chat", Version: "v1", Engine: "vllm", Image: "registry.local/chat@sha256:" + strings.Repeat("a", 64)}})
	check(t, err)
	return s, &ts, r
}
func deploy(id string) Deployment {
	return Deployment{Header: header(0), ClusterGeneration: 2, Spec: Spec{ID: id, Cluster: "east", Model: "chat", Version: "v1", Stage: "unified", SKU: "A100", Parallel: 1, Replicas: 1}}
}
func TestInventoryEvidence(t *testing.T) {
	s, now, r := setup(t)
	ctx := t.Context()
	other := observer
	other.Subject = "not-enrolled"
	_, err := Observe(ctx, s, other, r)
	code(t, err, "wrong-observer")
	_, err = Observe(ctx, s, observer, r)
	check(t, err)
	r.Nodes[0].Devices[1].UUID = "GPU-1"
	*now++
	r.At++
	r.RequestID = model.NewID()
	_, err = Observe(ctx, s, observer, r)
	code(t, err, "invalid-inventory")
	_, err = Deploy(ctx, s, op, deploy("one"))
	check(t, err)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "PROMOTE"})
	code(t, err, "warmup-required")
	list, err := Live(ctx, s, scope)
	check(t, err)
	if len(list) != 0 {
		t.Fatal(list)
	}
}
func observe(t *testing.T, s *control.Service, ts *int64, r Inventory, q int64) {
	t.Helper()
	*ts++
	r.At = *ts
	r.RequestID = model.NewID()
	p, err := Work(t.Context(), s, observer, "east")
	check(t, err)
	for _, i := range p.Intents {
		r.Readbacks = append(r.Readbacks, Readback{ID: i.Spec.ID, Generation: i.Generation, Digest: i.Digest(), Ready: i.Spec.Replicas, Actual: i.Spec.Replicas, Warm: true, Measured: true, Queue: q})
	}
	_, err = Observe(t.Context(), s, observer, r)
	check(t, err)
}
func TestCanaryRollback(t *testing.T) {
	s, now, r := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("one"))
	check(t, err)
	observe(t, s, now, r, 0)
	do := func(id, action string, v, w int64) error {
		_, err := Change(ctx, s, op, testRollout(id, action, "one", v, w))
		return err
	}
	check(t, do("one", "PROMOTE", 1, 0))
	_, err = Deploy(ctx, s, op, deploy("two"))
	check(t, err)
	observe(t, s, now, r, 0)
	check(t, do("two", "CANARY", 1, 10))
	list, err := Live(ctx, s, scope)
	check(t, err)
	if len(list) != 2 || list[0].Weight != 90 || list[1].Weight != 10 {
		t.Fatal(list)
	}
	code(t, do("two", "PROMOTE", 2, 0), "canary-evidence-required")
	*now += 30
	observe(t, s, now, r, 0)
	code(t, do("two", "PROMOTE", 2, 0), "business-evidence-required")
	submitWindow(t, s, *now, "two")
	check(t, do("two", "PROMOTE", 2, 0))
	check(t, do("two", "ROLLBACK", 3, 0))
	list, err = Live(ctx, s, scope)
	check(t, err)
	if len(list) != 1 || list[0].ID != "one" {
		t.Fatal(list)
	}
	*now += fleet.Freshness
	list, err = Live(ctx, s, scope)
	check(t, err)
	if len(list) != 0 {
		t.Fatal(list)
	}
}
func TestQuotaCASAndRelease(t *testing.T) {
	s, now, r := setup(t)
	ctx := t.Context()
	check(t, store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Put("quota/"+scope, platform.Quota{GPUs: 1}); return nil }))
	d := deploy("one")
	_, err := Deploy(ctx, s, op, d)
	check(t, err)
	_, err = Deploy(ctx, s, op, d)
	check(t, err)
	d.Spec.ID = "other"
	_, err = Deploy(ctx, s, op, d)
	code(t, err, "idempotency-conflict")
	observe(t, s, now, r, 0)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			_, err := Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "SCALE", Value: 0})
			errs <- err
		})
	}
	wg.Wait()
	a, b := <-errs, <-errs
	if a == nil {
		a, b = b, a
	}
	check(t, b)
	code(t, a, "stale-version")
	_, err = Deploy(ctx, s, op, deploy("two"))
	code(t, err, "gpu-quota")
	observe(t, s, now, r, 0)
	_, err = Deploy(ctx, s, op, deploy("two"))
	check(t, err)
}
func TestAutomaticScaleFenced(t *testing.T) {
	s, now, r := setup(t)
	ctx := t.Context()
	d := deploy("auto")
	d.Spec.Auto = Scaling{Min: 1, Max: 2, TargetQueue: 4, CooldownSec: 30}
	_, err := Deploy(ctx, s, op, d)
	check(t, err)
	*now += 30
	observe(t, s, now, r, 10)
	setUsed := func(n int64) {
		check(t, store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Put("ledger/pool-rate/pool", planner.Budget{Used: n}); return nil }))
	}
	setUsed(1)
	check(t, reconcile(ctx, s, scope, "east"))
	held, err := Work(ctx, s, observer, "east")
	check(t, err)
	if held.Intents[0].Generation != 1 || held.Intents[0].Spec.Replicas != 1 {
		t.Fatal("changed pinned backend while serving an active grant")
	}
	setUsed(0)
	check(t, reconcile(ctx, s, scope, "east"))
	check(t, reconcile(ctx, s, scope, "east"))
	p, err := Work(ctx, s, observer, "east")
	check(t, err)
	if p.Intents[0].Generation != 2 || p.Intents[0].Spec.Replicas != 2 {
		t.Fatal(p)
	}
}

func TestEnrollmentReceiptScope(t *testing.T) {
	ts := int64(100)
	s := service(&ts)
	ctx := t.Context()
	p := permit()
	_, err := Authorize(ctx, s, op, p)
	check(t, err)
	first := Enrollment{Header: header(0), Cluster: p.Config.ID, UID: p.UID}
	_, err = Enroll(ctx, s, observer, first)
	check(t, err)
	p.UID = "kube-other"
	p.Config.ID = "other"
	p.Config.Pool = "pool-other"
	p.RequestID = model.NewID()
	_, err = Authorize(ctx, s, op, p)
	check(t, err)
	first.Cluster = p.Config.ID
	first.UID = p.UID
	_, err = Enroll(ctx, s, observer, first)
	code(t, err, "idempotency-conflict")
	if _, err = store.Get[fleet.Cluster](ctx, s.DB, "fleet/"+scope+"other"); !errors.Is(err, store.Missing) {
		t.Fatal("created duplicate", err)
	}
}
func TestMemoryAndTopology(t *testing.T) {
	_, _, v := setup(t)
	a := v.Nodes[0].Devices[0]
	a.Parent = a.UUID
	a.UUID = "MIG-child"
	a.MIG = "1g.10gb"
	a.NVLink = []string{}
	v.Nodes[0].Devices = append(v.Nodes[0].Devices, a)
	result, err := summarize(v)
	check(t, err)
	if result.MemoryMiB != 160000 || result.Healthy != 1 {
		t.Fatal("MIG double-counted", result)
	}
	bad := Snapshot{Hardware: []Hardware{{SKU: "sku", GPUs: 4, Reserved: 4, Bins: []int64{2, 2}}}, Releases: []Release{{Intent: Intent{Spec: Spec{SKU: "sku", Parallel: 4}}, Reserved: 4}}}
	if bad.fits("sku") {
		t.Fatal("split parallel group")
	}
}
func TestStaleReadbackCannotReleaseOrRoute(t *testing.T) {
	s, now, v := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("guard"))
	check(t, err)
	observe(t, s, now, v, 0)
	old, err := Work(ctx, s, observer, "east")
	check(t, err)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "guard", Action: "SCALE", Value: 0})
	check(t, err)
	*now++
	v.At = *now
	v.RequestID = model.NewID()
	v.Readbacks = []Readback{{ID: "guard", Generation: 1, Digest: old.Intents[0].Digest(), Measured: true}}
	_, err = Observe(ctx, s, observer, v)
	code(t, err, "stale-readback")
	list, err := Summary(ctx, s, scope)
	check(t, err)
	if list.UsedGPUs != 1 {
		t.Fatal("released GPU without proof")
	}
}
func TestUnknownBlocksCanaryPromotion(t *testing.T) {
	s, now, r := setup(t)
	ctx := t.Context()
	for _, id := range []string{"main", "next"} {
		_, err := Deploy(ctx, s, op, deploy(id))
		check(t, err)
	}
	observe(t, s, now, r, 0)
	_, err := Change(ctx, s, op, Mutation{Header: header(1), ID: "main", Action: "PROMOTE"})
	check(t, err)
	_, err = Change(ctx, s, op, testRollout("next", "CANARY", "main", 1, 10))
	check(t, err)
	*now += 20
	r.At = *now
	r.RequestID = model.NewID()
	_, err = Observe(ctx, s, observer, r)
	check(t, err)
	*now += 12
	observe(t, s, now, r, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(2), ID: "next", Action: "PROMOTE"})
	code(t, err, "canary-evidence-required")
}

func TestInventoryPages(t *testing.T) {
	now := int64(100)
	s := service(&now)
	ctx := t.Context()
	for i := range 257 {
		id := fmt.Sprintf("cluster-%04d", i)
		check(t, store.Update(ctx, s.DB, func(tx *store.Tx) error {
			tx.Put("compute/cluster/"+scope+id, Snapshot{Cluster: id})
			return nil
		}))
	}
	dashboard, err := Summary(ctx, s, scope)
	check(t, err)
	if len(dashboard.Clusters) != 257 {
		t.Fatalf("incomplete inventory: %d clusters", len(dashboard.Clusters))
	}
}

func TestTargetLifetimeCappedBySourceEvidence(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		offset, sampledAt, until int64
	}{{"device", 0, 92, 137}, {"heartbeat", 36, 136, 175}} {
		t.Run(tc.name, func(t *testing.T) {
			s, now, v := setup(t)
			ctx := t.Context()
			_, err := Deploy(ctx, s, op, deploy("east-v1"))
			check(t, err)
			*now += tc.offset
			v.Nodes[0].DevicesAt = tc.sampledAt
			observe(t, s, now, v, 0)
			_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "east-v1", Action: "PROMOTE"})
			check(t, err)
			list, err := Live(ctx, s, scope)
			check(t, err)
			if len(list) != 1 || list[0].Until != tc.until {
				t.Fatal(list)
			}
			*now = tc.until
			list, err = Live(ctx, s, scope)
			check(t, err)
			if len(list) != 0 {
				t.Fatal("expired target", list)
			}
		})
	}
}

func TestZeroWeightNeedsDrainAfterRouteExpiry(t *testing.T) {
	for _, action := range []string{"DRAIN", "PROMOTE", "ROLLBACK"} {
		t.Run(action, func(t *testing.T) {
			s, now, r := setup(t)
			ctx := t.Context()
			for _, id := range []string{"a", "b"} {
				_, err := Deploy(ctx, s, op, deploy(id))
				check(t, err)
			}
			observe(t, s, now, r, 0)
			change := func(id, action string, v, value int64) error {
				_, err := Change(ctx, s, op, testRollout(id, action, "a", v, value))
				return err
			}
			check(t, change("a", "PROMOTE", 1, 0))
			id, version := "a", int64(3)
			if action == "DRAIN" {
				check(t, change("a", "DRAIN", 2, 0))
			} else {
				check(t, change("b", "CANARY", 1, 10))
				*now += 29
				observe(t, s, now, r, 0)
				if action == "PROMOTE" {
					submitWindow(t, s, *now, "b")
				}
				check(t, change("b", action, 2, 0))
				if action == "ROLLBACK" {
					id = "b"
				} else {
					version = 4
				}
			}
			down := func() error { return change(id, "SCALE", version, 0) }
			code(t, down(), "drain-unconfirmed")
			*now += platform.RoutingTTL - 1
			observe(t, s, now, r, 0)
			code(t, down(), "drain-unconfirmed")
			*now++
			code(t, down(), "drain-unconfirmed")
			observe(t, s, now, r, 1)
			code(t, down(), "drain-unconfirmed")
			observe(t, s, now, r, 0)
			check(t, down())
		})
	}
}

func TestInterruptedHealthResetsCanary(t *testing.T) {
	for _, source := range []string{"node", "heartbeat", "gap"} {
		t.Run(source, func(t *testing.T) {
			s, now, r := setup(t)
			ctx := t.Context()
			for _, id := range []string{"a", "b"} {
				_, err := Deploy(ctx, s, op, deploy(id))
				check(t, err)
			}
			heartbeat := func(healthy bool) {
				_, err := s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: r.Version, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: healthy, Peers: []string{}}})
				check(t, err)
			}
			if source == "gap" {
				*now += 32
				r.Nodes[0].DevicesAt = *now
				observe(t, s, now, r, 0)
				*now += 20
				r.Nodes[0].DevicesAt = *now
			}
			observe(t, s, now, r, 0)
			_, err := Change(ctx, s, op, Mutation{ID: "a", Header: header(1), Action: "PROMOTE"})
			check(t, err)
			_, err = Change(ctx, s, op, testRollout("b", "CANARY", "a", 1, 10))
			check(t, err)
			*now += 19
			if source == "node" {
				r.Nodes[0].Ready = false
			}
			if source == "heartbeat" {
				heartbeat(false)
			}
			observe(t, s, now, r, 0)
			*now += 11
			r.Nodes[0].Ready = true
			heartbeat(true)
			observe(t, s, now, r, 0)
			_, err = Change(ctx, s, op, Mutation{ID: "b", Header: header(2), Action: "PROMOTE"})
			code(t, err, "canary-evidence-required")
		})
	}
}
