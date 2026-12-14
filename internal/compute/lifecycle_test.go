package compute

import (
	"context"
	"strings"
	"testing"

	"infershift/internal/compute/engine"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
)

func TestAuditFailedRollout(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("one"))
	check(t, err)
	work, err := Work(ctx, s, observer, "east")
	check(t, err)
	i := work.Intents[0]
	*now++
	inv.At = *now
	inv.RequestID = model.NewID()
	inv.Readbacks = []Readback{{ID: i.Spec.ID, Generation: i.Generation, Digest: i.Digest(), Issue: "deployment-unconfirmed"}}
	_, err = Observe(ctx, s, observer, inv)
	check(t, err)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "SCALE", Value: 0})
	code(t, err, "readback-required")
	v, err := store.Get[Snapshot](ctx, s.DB, "compute/cluster/"+scope+"east")
	check(t, err)
	if v.Releases[0].Reserved != 1 || v.Releases[0].State != "HOLD" {
		t.Fatal(v)
	}
	cancel := Mutation{Header: header(1), ID: "one", Action: "CANCEL"}
	first, err := Change(ctx, s, op, cancel)
	check(t, err)
	again, err := Change(ctx, s, op, cancel)
	check(t, err)
	if first != again || first.State != "CANCELLING" || first.Version != 2 {
		t.Fatal(first, again)
	}
	work, err = Work(ctx, s, observer, "east")
	check(t, err)
	stop := work.Intents[0]
	if stop.Generation != 2 || stop.Spec.Replicas != 0 || work.Reserved["one"] != 1 {
		t.Fatal(work)
	}
	*now++
	inv.At = *now
	inv.RequestID = model.NewID()
	_, err = Observe(ctx, s, observer, inv)
	code(t, err, "stale-readback")
	proof := Readback{ID: "one", Generation: stop.Generation, Digest: stop.Digest(), Measured: true}
	for _, b := range []Readback{{ID: "one", Generation: stop.Generation, Digest: stop.Digest(), Issue: "deployment-unconfirmed"}, proof} {
		*now++
		inv.At = *now
		inv.RequestID = model.NewID()
		inv.Readbacks = []Readback{b}
		_, err = Observe(ctx, s, observer, inv)
		check(t, err)
		view, err := Summary(ctx, s, scope)
		check(t, err)
		if view.UsedGPUs != 1 || view.Clusters[0].Releases[0].State == "STOPPED" {
			t.Fatal("released without fenced cleanup proof", view)
		}
	}
}

func TestAuditRetireWithGPU(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("one"))
	check(t, err)
	observe(t, s, now, inv, 0)
	version := int64(2)
	for _, action := range []string{"DRAIN", "MAINTAIN"} {
		*now++
		_, err = s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: version, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: true, Drained: true, Peers: []string{}}})
		check(t, err)
		res, err := s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: action, Version: version, Config: permit().Config})
		check(t, err)
		version = res.Version
	}
	v, err := store.Get[Snapshot](ctx, s.DB, "compute/cluster/"+scope+"east")
	check(t, err)
	if v.Releases[0].Reserved != 1 || v.Releases[0].Spec.Replicas != 1 {
		t.Fatal(v)
	}
	report := func() {
		*now++
		_, err = s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: version, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: true, Drained: true, Peers: []string{}}})
		check(t, err)
	}
	retire := func() error {
		_, err := s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: "RETIRE", Version: version, Config: permit().Config})
		return err
	}
	report()
	code(t, retire(), "deployment-active")
	work, err := Work(ctx, s, observer, "east")
	check(t, err)
	inv.Version = work.Generation
	observe(t, s, now, inv, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "SCALE", Value: 2})
	code(t, err, "heartbeat-required")
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "SCALE", Value: 0})
	check(t, err)
	code(t, retire(), "deployment-active")
	observe(t, s, now, inv, 0)
	check(t, retire())
	_, err = Work(ctx, s, observer, "east")
	code(t, err, "wrong-observer")
}

func TestAuditUnavailablePrimary(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	change := func(id, action string, version, value int64) error {
		_, err := Change(ctx, s, op, testRollout(id, action, "one", version, value))
		return err
	}
	_, err := Deploy(ctx, s, op, deploy("one"))
	check(t, err)
	observe(t, s, now, inv, 0)
	check(t, change("one", "PROMOTE", 1, 0))
	_, err = Deploy(ctx, s, op, deploy("two"))
	check(t, err)
	observe(t, s, now, inv, 0)
	check(t, change("two", "CANARY", 1, 10))
	work, err := Work(ctx, s, observer, "east")
	check(t, err)
	*now += 31
	inv.At = *now
	inv.RequestID = model.NewID()
	for _, i := range work.Intents {
		b := Readback{ID: i.Spec.ID, Generation: i.Generation, Digest: i.Digest(), Actual: 1, Ready: 1, Warm: true, Measured: true}
		if b.ID == "one" {
			b.Issue = "deployment-unconfirmed"
			b.Ready = 0
			b.Warm = false
		}
		inv.Readbacks = append(inv.Readbacks, b)
	}
	_, err = Observe(ctx, s, observer, inv)
	check(t, err)
	live, err := Live(ctx, s, scope)
	check(t, err)
	if len(live) != 1 || live[0].ID != "two" {
		t.Fatal(live)
	}
	code(t, change("two", "PROMOTE", 2, 0), "canary-evidence-required")
	code(t, change("two", "ROLLBACK", 2, 0), "rollback-unavailable")
	code(t, change("one", "DRAIN", 3, 0), "canary-in-progress")
	code(t, change("two", "DRAIN", 2, 0), "canary-in-progress")
	check(t, change("two", "ABORT", 2, 0))
	live, err = Live(ctx, s, scope)
	check(t, err)
	if len(live) != 0 {
		t.Fatal("group still live", live)
	}
	code(t, change("two", "PROMOTE", 3, 0), "group-frozen")
	code(t, change("two", "RESUME", 3, 0), "drain-unconfirmed")
	*now += 9
	inv.Readbacks = nil
	observe(t, s, now, inv, 0)
	code(t, change("two", "RESUME", 3, 0), "rollback-unavailable")
	check(t, change("one", "RESUME", 4, 0))
	live, err = Live(ctx, s, scope)
	check(t, err)
	if len(live) != 1 || live[0].ID != "one" || live[0].Weight != 100 {
		t.Fatal(live)
	}
}
func TestAuditScaleIsolation(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	*now++
	_, err := s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: 2, Sample: fleet.Sample{At: *now, GPUs: 3, Healthy: true, Peers: []string{}}})
	check(t, err)
	node := &inv.Nodes[0]
	node.GPUs = 3
	node.Devices = append(node.Devices, Device{UUID: "GPU-3", SKU: "A100", NUMA: "0", MemoryMiB: 80000, UsedMiB: 120, NVLink: []string{}, Healthy: true})
	observe(t, s, now, inv, 0)
	for i, id := range []string{"down", "up"} {
		d := deploy(id)
		d.Spec.Replicas = int64(2 - i)
		d.Spec.Auto = Scaling{Min: 1, Max: 2, TargetQueue: 4, CooldownSec: 30}
		_, err = Deploy(ctx, s, op, d)
		check(t, err)
	}
	work, err := Work(ctx, s, observer, "east")
	check(t, err)
	for _, i := range work.Intents {
		b := Readback{ID: i.Spec.ID, Generation: i.Generation, Digest: i.Digest(), Actual: i.Spec.Replicas, Ready: i.Spec.Replicas, Warm: true, Measured: true}
		if b.ID == "up" {
			b.Queue = 10
		}
		inv.Readbacks = append(inv.Readbacks, b)
	}
	*now += 30
	for range 3 {
		*now++
		inv.At = *now
		inv.RequestID = model.NewID()
		_, err = Observe(ctx, s, observer, inv)
		check(t, err)
	}
	check(t, reconcile(ctx, s, scope, "east"))
	v, err := store.Get[Snapshot](ctx, s.DB, "compute/cluster/"+scope+"east")
	check(t, err)
	if v.find("down").Spec.Replicas != 1 || v.find("down").Reserved != 2 || v.find("up").Spec.Replicas != 1 {
		t.Fatal(v)
	}
	inv.Readbacks[0] = Readback{ID: "down", Generation: 2, Digest: v.find("down").Digest(), Actual: 1, Ready: 1, Warm: true, Measured: true}
	*now++
	inv.At = *now
	inv.RequestID = model.NewID()
	_, err = Observe(ctx, s, observer, inv)
	check(t, err)
	check(t, reconcile(ctx, s, scope, "east"))
	work, err = Work(ctx, s, observer, "east")
	check(t, err)
	if work.Reserved["up"] != 2 || work.Reserved["down"] != 1 {
		t.Fatal(work)
	}
}

func TestDeploymentRequiresSelectedGeneration(t *testing.T) {
	s, _, _ := setup(t)
	_, err := Deploy(t.Context(), s, op, Deployment{Header: header(0), Spec: deploy("stale").Spec})
	code(t, err, "stale-target")
}

func TestCancellationNeedsIdleProofOnce(t *testing.T) {
	for _, status := range []string{"STOPPED", "ABSENT"} {
		t.Run(status, func(t *testing.T) {
			s, now, inv := setup(t)
			ctx := t.Context()
			_, err := Deploy(ctx, s, op, deploy("one"))
			check(t, err)
			_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "CANCEL"})
			check(t, err)
			work, err := Work(ctx, s, observer, "east")
			check(t, err)
			stop := work.Intents[0]
			if !stop.Cancel {
				t.Fatal(stop)
			}
			proof := Readback{ID: "one", Generation: stop.Generation, Digest: stop.Digest(), Measured: true, Cleanup: status}
			for _, active := range []int64{1, 0, 0} {
				*now++
				inv.At = *now
				inv.RequestID = model.NewID()
				proof.Active = active
				inv.Readbacks = []Readback{proof}
				_, err = Observe(ctx, s, observer, inv)
				check(t, err)
				_, err = Observe(ctx, s, observer, inv)
				check(t, err)
				got, err := Summary(ctx, s, scope)
				check(t, err)
				if got.UsedGPUs != active || got.Clusters[0].Releases[0].Stopped() != (active == 0) {
					t.Fatal(got)
				}
			}
			_, err = Change(ctx, s, op, Mutation{Header: header(2), ID: "one", Action: "SCALE", Value: 1})
			code(t, err, "invalid-state")
		})
	}
}

func TestRevalidatePinnedTargetsInTransaction(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	checkPinned := func(id string, version int64) error {
		return store.Update(ctx, s.DB, func(tx *store.Tx) error {
			return ValidateTargets(tx, scope, map[string]map[string]int64{"east": {id: version}}, *now)
		})
	}
	_, err := Deploy(ctx, s, op, deploy("one"))
	check(t, err)
	observe(t, s, now, inv, 0)
	if err = checkPinned("one", 1); err == nil {
		t.Fatal("zero weight accepted")
	}
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "PROMOTE"})
	check(t, err)
	check(t, checkPinned("one", 2))
	for _, q := range []struct {
		id       string
		revision int64
	}{{"one", 1}, {"missing", 2}} {
		if err = checkPinned(q.id, q.revision); err == nil {
			t.Fatal(q)
		}
	}
	*now += Freshness
	if err = checkPinned("one", 2); err == nil {
		t.Fatal("expired target accepted")
	}
}

func TestSiteCapabilitiesBlockUnsupportedStagesAndRuntimeDrift(t *testing.T) {
	s, now, inv := setup(t)
	inv.Site = &engine.Site{Schema: 1, Apply: true}
	observe(t, s, now, inv, 0)
	d := deploy("test")
	d.Spec.Stage = "decode"
	_, err := Deploy(t.Context(), s, op, d)
	code(t, err, "site-capability-required")
	inv.Site.Runtimes = []engine.Runtime{{Engine: "vllm", Version: "1.0", Image: "registry.local/chat@sha256:" + strings.Repeat("a", 64), Stages: []string{"decode"}, Handoff: true}}
	observe(t, s, now, inv, 0)
	_, err = Deploy(t.Context(), s, op, d)
	check(t, err)
	observe(t, s, now, inv, 0)
	_, err = Change(t.Context(), s, op, Mutation{Header: header(1), Action: "PROMOTE", ID: "test"})
	code(t, err, "warmup-required")
}

type retirementRace struct {
	store.Backend
	before func() error
}

func (r *retirementRace) Commit(ctx context.Context, versions map[string]int64, changes map[string][]byte) (bool, error) {
	if r.before != nil && changes["fleet/"+scope+"east"] != nil {
		run := r.before
		r.before = nil
		if err := run(); err != nil {
			return false, err
		}
	}
	return r.Backend.Commit(ctx, versions, changes)
}

func TestRetireRechecksConcurrentLegacySnapshot(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("old"))
	check(t, err)
	observe(t, s, now, inv, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "old", Action: "SCALE"})
	check(t, err)
	version := int64(2)
	for _, action := range []string{"DRAIN", "MAINTAIN", "RETIRE"} {
		*now++
		_, err = s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: version, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: true, Drained: true, Peers: []string{}}})
		check(t, err)
		cmd := fleet.Command{RequestID: model.NewID(), Action: action, Version: version, Config: permit().Config}
		if action == "RETIRE" {
			inv.Version = version
			observe(t, s, now, inv, 0)
			original := s.DB
			s.DB = &retirementRace{Backend: original, before: func() error {
				return store.Update(ctx, original, func(tx *store.Tx) error {
					var snap Snapshot
					key := "compute/cluster/" + scope + "east"
					if err := tx.Read(key, &snap); err != nil {
						return err
					}
					snap.Releases[0].Observed.Measured = false
					tx.Put(key, snap)
					return nil
				})
			}}
			_, err = s.Fleet().Command(ctx, op.FleetActor(), cmd)
			code(t, err, "deployment-active")
			observe(t, s, now, inv, 0)
			check(t, store.Update(ctx, original, func(tx *store.Tx) error {
				var c fleet.Cluster
				key := "fleet/" + scope + "east"
				if err := tx.Read(key, &c); err != nil {
					return err
				}
				c.Generation = 0
				tx.Put(key, c)
				return nil
			}))
		}
		result, err := s.Fleet().Command(ctx, op.FleetActor(), cmd)
		check(t, err)
		version = result.Version
	}
}

func TestZeroReplicasWithoutMeasurementsRemainPending(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("unknown"))
	check(t, err)
	observe(t, s, now, inv, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "unknown", Action: "SCALE"})
	check(t, err)
	p, err := Work(ctx, s, observer, "east")
	check(t, err)
	*now++
	inv.At = *now
	inv.RequestID = model.NewID()
	inv.Readbacks = []Readback{{ID: "unknown", Generation: 2, Digest: p.Intents[0].Digest()}}
	_, err = Observe(ctx, s, observer, inv)
	check(t, err)
	_, err = Change(ctx, s, op, Mutation{Header: header(2), ID: "unknown", Action: "SCALE", Value: 1})
	code(t, err, "readback-required")
}
